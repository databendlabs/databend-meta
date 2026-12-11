#!/usr/bin/env python3
"""
E2E raft-protocol backward compatibility test for databend-meta.

Verifies that the current-source binary stays interoperable with one or
more released versions across the raft wire protocol (RequestVote,
AppendEntries, InstallSnapshot) and persisted on-disk formats (raft log,
state-machine snapshot). Each pinned old version lives in its own `bin-<tag>/`
workspace; the current source tree is built in `bin-current/`.

For every `(test, old_version, direction)` triple, the orchestrator brings
up a cluster with current↔old assigned to the raft roles required by that
scenario. Most tests use a 2-node leader/follower cluster; election tests add
a third voter. The test observes raft state through `/v1/ctrl/status` and
asserts exported state-machine content instead of checking that a specific
RPC endpoint was invoked.

Adding a new old version is a standalone workspace creation: create
`bin-v<NEW_TAG>/`, write an independent `src/main.rs` for that tag, edit
`Cargo.toml` to point at the new tag, and fix any divergent API locally. Do
not use `include!` to share shim code between versions. The orchestrator
auto-discovers `bin-v*` directories at startup.

Usage:
    python3 test_meta_meta.py                                          # build and run full matrix
    python3 test_meta_meta.py --skip-build                             # skip cargo build
    python3 test_meta_meta.py --test SnapshotReplication               # one test, all old versions
    python3 test_meta_meta.py --test RestartReplication
    python3 test_meta_meta.py --test ElectionAfterLeaderLoss
    python3 test_meta_meta.py --test LaggedFollowerLogCatchup
    python3 test_meta_meta.py --test DataDirUpgrade
    python3 test_meta_meta.py --old-version v1.2.873                   # one old version, both directions
    python3 test_meta_meta.py --direction current-to-old               # only one direction
    python3 test_meta_meta.py --direction old-to-current
    python3 test_meta_meta.py --keep-data                              # preserve .test-data
"""

import argparse
import functools
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable, Optional


SCRIPT_DIR = Path(__file__).parent

# Convention for binary directories under SCRIPT_DIR:
#   bin-current/          — workspace with path deps on the working source tree
#   bin-v<tag>/           — workspace with git deps pinned to a released tag
#
# `discover_versions()` enumerates these and exposes them as a `name -> binary`
# map, where the name is the directory's suffix after `bin-` (so `bin-current`
# becomes `current`, `bin-v260205.4.0` becomes `v260205.4.0`). Names appear in
# CLI flags, role tags, and direction arrows — making them user-visible.
CURRENT_VERSION = "current"
BIN_DIR_PREFIX = "bin-"


def discover_versions() -> dict[str, Path]:
    """Map version name -> path of its built binary.

    Scans `SCRIPT_DIR` for directories matching `bin-<name>` and returns
    `{name: <dir>/target/debug/databend-meta-compat}` for each. The current
    source tree is the entry whose name is `current`; everything else is an
    old version. Raises if `bin-current/` is missing — the test is meaningless
    without it.
    """
    versions: dict[str, Path] = {}
    for d in sorted(SCRIPT_DIR.iterdir()):
        if not d.is_dir() or not d.name.startswith(BIN_DIR_PREFIX):
            continue
        name = d.name[len(BIN_DIR_PREFIX):]
        versions[name] = d / "target" / "debug" / "databend-meta-compat"
    if CURRENT_VERSION not in versions:
        raise RuntimeError(
            f"missing {BIN_DIR_PREFIX}{CURRENT_VERSION}/ under {SCRIPT_DIR}; "
            "the compat test needs the current source tree as one endpoint"
        )
    return versions


BINARIES: dict[str, Path] = discover_versions()
OLD_VERSIONS: list[str] = sorted(v for v in BINARIES if v != CURRENT_VERSION)


# The `--via` values of the `upsert` subcommand: the client RPC that carries a
# write, and so the raft log command it becomes (`Cmd::Transaction`,
# `Cmd::UpsertKV`, `Cmd::KvTransaction`). A binary lists the ones its version
# supports with `write-methods`; this order is the rotation order.
WRITE_METHODS: list[str] = ["transaction", "kv-api", "kv-transaction"]

# The write methods whose RPC a node that is not the leader forwards to the
# leader, through `RaftService.Forward`. Such a node answers `KvTransaction`
# with the leader's address instead, for the client to retry there.
FORWARDED_WRITE_METHODS: frozenset[str] = frozenset(["transaction", "kv-api"])

# The version from which `AppliedState` names the reply of a transaction
# `KvTransactionReply`; earlier versions name it `TxnReply`. The current
# version decodes both. A release from this one on decodes only
# `KvTransactionReply`, and an earlier one only `TxnReply`, so a follower of
# an earlier release cannot decode the reply of a later leader. That is a
# known gap, not covered here: a leader cannot tell which a follower decodes.
TXN_REPLY_RENAMED_IN = (260312, 0, 0)

# The prefix of every key that `Node.feed_data()` writes.
KEY_PREFIX = "test_key_"

# TTL of every other round of writes: long enough that no record expires
# during a test, so records with and without expiration metadata both cross
# versions.
WRITE_TTL_MS = 3_600_000

# TTL with which `Node.feed_data()` rewrites a key to make it expire. Every
# node removes expired records before it applies a log entry, so an entry
# that the leader proposes more than this many milliseconds after the rewrite
# removes the record on every node.
EXPIRE_TTL_MS = 1


@functools.cache
def write_methods_of(version: str) -> frozenset[str]:
    """The write methods that `version`'s binary supports."""
    cmd = [str(BINARIES[version]), "write-methods"]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return frozenset(result.stdout.split())


def common_write_methods(versions: Iterable[str]) -> list[str]:
    """The write methods that every version in `versions` supports.

    A follower must decode every command the leader logs, so a cluster writes
    only with methods that all its versions know.
    """
    versions = list(versions)
    return [m for m in WRITE_METHODS if all(m in write_methods_of(v) for v in versions)]


def names_kv_transaction_reply(version: str) -> bool:
    """Whether `version` names the reply of a transaction
    `KvTransactionReply`; see `TXN_REPLY_RENAMED_IN`."""
    if version == "current":
        return True
    release = tuple(int(x) for x in version.removeprefix("v").split("."))
    return release >= TXN_REPLY_RENAMED_IN


def decodes_transaction_reply(follower: str, leader: str) -> bool:
    """Whether `follower` decodes the reply of `leader` to a forwarded
    `transaction`; see `TXN_REPLY_RENAMED_IN`."""
    if follower == "current":
        return True
    return names_kv_transaction_reply(follower) == names_kv_transaction_reply(leader)


def forwarded_write_methods(methods: list[str], follower: str, leader: str) -> list[str]:
    """The methods of `methods` that `follower` forwards to `leader`, and
    whose reply `follower` decodes."""
    decodes = decodes_transaction_reply(follower, leader)
    return [
        m for m in methods
        if m in FORWARDED_WRITE_METHODS and (m != "transaction" or decodes)
    ]


def write_plan(i: int, methods: list[str]) -> tuple[str, Optional[int]]:
    """The method and TTL with which `Node.feed_data()` writes `test_key_<i>`.

    Key `i` uses `methods[i % len(methods)]`, and every other round through
    `methods` carries `WRITE_TTL_MS`, so consecutive keys cover each method
    with and without expiration metadata.
    """
    via = methods[i % len(methods)]
    ttl_ms = WRITE_TTL_MS if (i // len(methods)) % 2 == 1 else None
    return via, ttl_ms


def removal_plan(i: int) -> Optional[str]:
    """How `Node.feed_data()` removes `test_key_<i>` after writing it.

    In each block of 5 keys, key 3 is rewritten with `EXPIRE_TTL_MS` so that
    it expires (`"expire"`), and key 4 is deleted (`"delete"`); the other
    keys stay (`None`). A removal goes through the method that wrote the
    key, so removals vary in method and in TTL as the writes do.
    """
    return {3: "expire", 4: "delete"}.get(i % 5)


@dataclass
class Fed:
    """What a test wrote, and so what every node must hold when it ends.

    `values` maps each key that must exist to its value. `ttl_keys` holds the
    keys whose last write carried `WRITE_TTL_MS`; the other keys have no
    expiration. `removed` holds the keys that were deleted or expired, which
    must not exist.
    """

    values: dict[str, str] = field(default_factory=dict)
    ttl_keys: set[str] = field(default_factory=set)
    removed: set[str] = field(default_factory=set)

    def put(self, key: str, value: str, with_ttl: bool) -> None:
        self.values[key] = value
        self.removed.discard(key)
        if with_ttl:
            self.ttl_keys.add(key)
        else:
            self.ttl_keys.discard(key)

    def remove(self, key: str) -> None:
        self.values.pop(key, None)
        self.ttl_keys.discard(key)
        self.removed.add(key)

    def update(self, other: "Fed") -> None:
        """Apply the writes of `other`, which came after those of `self`.

        Within `other`, every removal came after every put.
        """
        for key, value in other.values.items():
            self.put(key, value, key in other.ttl_keys)
        for key in other.removed:
            self.remove(key)


# --- output helpers ---------------------------------------------------------
#
# All console output goes through these helpers so the test log has a uniform,
# scannable shape:
#
#   ┌────────────────────────────────────────────────────────────────────┐
#   │ TEST: <description>                                                │
#   └────────────────────────────────────────────────────────────────────┘
#     [current/1]      starting --single
#     [current/1]      ready (pid=12345, grpc=127.0.0.1:28201)
#     [current/1]      feed test_key_0..9 (10 keys)
#     [v260205.4.0/2]  wait: follower joined cluster as voter
#              ✓ voters=[1, 2] term=1 leader=1 applied=26 snapshot=13 purged=13
#     [verify]         node1-raw: 20/20 expected keys present ✓
#
# The leading two-space indent inside each section keeps the test body visually
# distinct from the box-drawn headers and the final PASSED line. Role tags
# (`current/1`, `v260205.4.0/2`, …) vary in width because tags vary in length;
# this is accepted in exchange for showing which version owns each line.

INDENT = "  "
WAIT_OK = " " * 9 + "✓ "  # aligns with the column after "[role] "

def hr(title: str = "") -> None:
    """Print a section header with a horizontal rule."""
    width = 72
    print()
    print("┌" + "─" * (width - 2) + "┐")
    if title:
        print(f"│ {title:<{width - 4}} │")
    print("└" + "─" * (width - 2) + "┘")


def step(role: str, msg: str) -> None:
    """One step in the test, prefixed with the role tag (e.g. `[old/1]`)."""
    print(f"{INDENT}[{role}] {msg}")


def detail(msg: str) -> None:
    """Indented continuation of the previous step (e.g. wait result)."""
    print(f"{INDENT}{WAIT_OK}{msg}")


def banner(msg: str) -> None:
    """Top-level status line (PASSED / ALL TESTS PASSED)."""
    print()
    print(f"{INDENT}{msg}")


def format_status(s: dict) -> str:
    """One-line summary of the fields that drive `wait_status` predicates."""
    def v(x):
        return str(x) if x is not None else "-"
    return (
        f"voters={s['voters']} term={s['current_term']} "
        f"leader={v(s['current_leader'])} applied={v(s['last_applied_index'])} "
        f"snapshot={v(s['snapshot_index'])} purged={v(s['purged_index'])}"
    )


def format_indices(indices: list[int]) -> str:
    """Format a list of contiguous ints as `0..9 (10 keys)`."""
    if not indices:
        return "(no keys)"
    if indices == list(range(indices[0], indices[-1] + 1)):
        return f"test_key_{indices[0]}..{indices[-1]} ({len(indices)} keys)"
    return f"{indices} ({len(indices)} keys)"


def wait_tcp_port(port: int, timeout: int = 30) -> None:
    """Block until a TCP port accepts connections, or raise TimeoutError."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.settimeout(1)
                sock.connect(("127.0.0.1", port))
                return
        except (socket.error, socket.timeout):
            time.sleep(0.5)
    raise TimeoutError(f"Port {port} did not become available within {timeout}s")


class Node:
    """A single databend-meta-compat node.

    Owns its identity (`node_id`, `version`), endpoints derived from `node_id`
    (admin/grpc/raft addresses), the on-disk raft directory, and — once
    started — the subprocess handle. Methods wrap the binary's subcommands and
    the admin HTTP endpoints so a test reads as operations on this node, not
    a sequence of (version, node_id) tuples.
    """

    def __init__(
        self,
        node_id: int,
        version: str,
        binary: Path,
        raft_dir: Path,
        log_path: Path,
    ):
        self.node_id = node_id
        self.version = version  # "current" or a tag like "v260205.4.0"
        self.binary = binary
        self.raft_dir = raft_dir
        self.log_path = log_path
        self.admin_port = 28100 + node_id
        self.grpc_port = 28200 + node_id
        self.raft_port = 28300 + node_id
        self.admin_addr = f"127.0.0.1:{self.admin_port}"
        self.grpc_addr = f"127.0.0.1:{self.grpc_port}"
        self.raft_addr = f"127.0.0.1:{self.raft_port}"
        self.process: Optional[subprocess.Popen] = None

    @property
    def role(self) -> str:
        """Tag used as the line prefix in test output, e.g. `old/1`."""
        return f"{self.version}/{self.node_id}"

    # --- lifecycle ---

    def start(self, extra_args: list[str]) -> None:
        """Run `serve`; block until the gRPC port accepts connections."""
        self.raft_dir.mkdir(parents=True, exist_ok=True)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)

        cmd = [
            str(self.binary),
            "serve",
            "--id", str(self.node_id),
            "--admin-api-address", self.admin_addr,
            "--grpc-api-address", self.grpc_addr,
            "--raft-listen-host", "127.0.0.1",
            "--raft-advertise-host", "127.0.0.1",
            "--raft-api-port", str(self.raft_port),
            "--raft-dir", str(self.raft_dir),
            "--max-applied-log-to-keep", "0",
            "--log-stderr-on",
            "--log-stderr-level", "DEBUG",
            *extra_args,
        ]
        # Show only the differentiating flags (`--single`, `--join …`); the
        # boilerplate is the same for every start and adds noise.
        step(self.role, f"starting {' '.join(extra_args)}")

        log_fd = open(self.log_path, "w")
        self.process = subprocess.Popen(cmd, stderr=log_fd, stdout=log_fd)

        wait_tcp_port(self.grpc_port, timeout=30)
        step(self.role, f"ready (pid={self.process.pid}, grpc={self.grpc_addr})")

    def stop(self) -> None:
        """Stop gracefully (SIGTERM, then SIGKILL after 10s)."""
        if self.process is None:
            return
        try:
            self.process.send_signal(signal.SIGTERM)
        except OSError:
            pass
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        step(self.role, "stopped")
        self.process = None

    # --- gRPC subcommands ---

    def upsert(
        self,
        key: str,
        value: Optional[str],
        via: str,
        ttl_ms: Optional[int] = None,
    ) -> None:
        """Write `value` to `key`, or delete `key` if `value` is None, via the
        binary's `upsert` subcommand.

        `via` is one of `WRITE_METHODS`.
        """
        op = "delete" if value is None else "upsert"
        cmd = [
            str(self.binary),
            "upsert",
            "--grpc-api-address", self.grpc_addr,
            "--key", key,
            "--via", via,
        ]
        cmd += ["--delete"] if value is None else ["--value", value]
        if ttl_ms is not None:
            cmd += ["--ttl-ms", str(ttl_ms)]
        result = subprocess.run(cmd, capture_output=True, text=True)
        if result.returncode != 0:
            step(self.role, f"{op} FAILED for key={key} via={via}")
            print(f"          stdout: {result.stdout}")
            print(f"          stderr: {result.stderr}")
            raise RuntimeError(f"{op} failed on {self.role} for key={key} via={via}")

    def feed_data(self, indices: Iterable[int], methods: list[str]) -> Fed:
        """Upsert `test_key_<i> = test_value_<i>_data` for each i in `indices`,
        then remove some of them.

        `write_plan()` picks the method and TTL of each key, and
        `removal_plan()` the keys to expire or delete. A record expires only
        when a log entry proposed more than `EXPIRE_TTL_MS` later is applied,
        so every expiring key is rewritten before any key is deleted, and the
        deletes start only after that TTL has passed. Pass the methods that
        every version in the cluster supports; see `common_write_methods()`.

        Returns what was fed.
        """
        indices = list(indices)
        expiring = [i for i in indices if removal_plan(i) == "expire"]
        deleting = [i for i in indices if removal_plan(i) == "delete"]
        if expiring and not deleting:
            raise ValueError(f"no key is deleted after the expiring keys {expiring}")

        step(
            self.role,
            f"feed {format_indices(indices)} via {', '.join(methods)}; "
            f"expire {expiring}, delete {deleting}",
        )
        fed = Fed()
        for i in indices:
            key = f"{KEY_PREFIX}{i}"
            value = f"test_value_{i}_data"
            via, ttl_ms = write_plan(i, methods)
            self.upsert(key, value, via, ttl_ms)
            fed.put(key, value, with_ttl=ttl_ms is not None)

        for i in expiring:
            via, _ = write_plan(i, methods)
            self.upsert(f"{KEY_PREFIX}{i}", f"test_value_{i}_data", via, EXPIRE_TTL_MS)
            fed.remove(f"{KEY_PREFIX}{i}")
        if expiring:
            # A rewritten key expires at its proposal time plus
            # `EXPIRE_TTL_MS`, and only an entry stamped later than that
            # removes it. The leader stamps an entry with its wall clock in
            # whole milliseconds when it proposes it, before the upsert
            # returns, so after sleeping `EXPIRE_TTL_MS + 1` ms the first
            # delete is stamped later than every rewritten key's expiry.
            time.sleep((EXPIRE_TTL_MS + 1) / 1000)

        for i in deleting:
            via, _ = write_plan(i, methods)
            self.upsert(f"{KEY_PREFIX}{i}", None, via)
            fed.remove(f"{KEY_PREFIX}{i}")
        return fed

    def read(self, via: str, keys: list[str]) -> dict[str, Optional[str]]:
        """Read through the binary's `read` subcommand, which sends one
        `KvReadV1` request to this node.

        `via` is `get` or `list`, with one key or prefix in `keys`, or `mget`.
        Returns each record the node streams back, as key and value; a key
        that `get` or `mget` finds no record of has the value None.
        """
        cmd = [
            str(self.binary),
            "read",
            "--grpc-api-address", self.grpc_addr,
            "--via", via,
        ]
        for key in keys:
            cmd += ["--key", key]
        result = subprocess.run(cmd, capture_output=True, text=True)
        if result.returncode != 0:
            step(self.role, f"read FAILED via={via} keys={keys}")
            print(f"          stdout: {result.stdout}")
            print(f"          stderr: {result.stderr}")
            raise RuntimeError(f"read failed on {self.role} via={via}")

        got: dict[str, Optional[str]] = {}
        for line in result.stdout.splitlines():
            key, value = json.loads(line)
            got[key] = value
        return got

    def export(self, output: Path) -> None:
        """Export state machine data via the binary's `export` subcommand."""
        cmd = [str(self.binary), "export", "--grpc-api-address", self.grpc_addr]
        step(self.role, f"export → {output.name}")
        with open(output, "w") as f:
            subprocess.run(cmd, stdout=f, check=True)

    # --- admin HTTP endpoints ---

    def trigger_snapshot(self) -> None:
        """POST /v1/ctrl/trigger_snapshot. Available on both old and new."""
        url = f"http://{self.admin_addr}/v1/ctrl/trigger_snapshot"
        step(self.role, "trigger snapshot")
        urllib.request.urlopen(url).read()

    def get_status(self) -> dict:
        """GET /v1/ctrl/status. Available on new-version nodes only."""
        url = f"http://{self.admin_addr}/v1/ctrl/status"
        with urllib.request.urlopen(url, timeout=5) as resp:
            return json.loads(resp.read().decode())

    def wait_status(
        self,
        predicate: Callable[[dict], bool],
        desc: str,
        timeout: int = 30,
    ) -> dict:
        """Poll /v1/ctrl/status until `predicate(status)` holds, or raise.

        On timeout the error includes the last observed status, so post-mortems
        show exactly what condition was missed.
        """
        step(self.role, f"wait: {desc}")
        deadline = time.time() + timeout
        last: Optional[dict] = None
        while time.time() < deadline:
            try:
                last = self.get_status()
                if predicate(last):
                    detail(format_status(last))
                    return last
            except (urllib.error.URLError, ConnectionError, json.JSONDecodeError):
                pass
            time.sleep(0.2)
        raise TimeoutError(
            f"{self.role} timeout after {timeout}s waiting for: {desc}; "
            f"last status: {last}"
        )


class TestContext:
    """Test environment with version assignment per raft role.

    Node 1 is always the leader; node 2 always joins as follower. Their
    binary versions are parameterized by `leader_version` /
    `follower_version`, so the same test exercises both `current→<old>` and
    `<old>→current` by instantiating two contexts with the assignment
    swapped. Tests that need a third voter can create it with `make_node()`;
    the extra node is tracked for cleanup but does not change the direction
    label.

    All nodes share `data_dir` for their per-node raft directories and log
    files. `cleanup()` stops tracked processes and wipes `data_dir`.
    """

    def __init__(self, leader_version: str, follower_version: str):
        self.leader_version = leader_version
        self.follower_version = follower_version
        self.data_dir = SCRIPT_DIR / ".test-data"
        self.leader = Node(
            node_id=1,
            version=leader_version,
            binary=BINARIES[leader_version],
            raft_dir=self.data_dir / "meta_1",
            log_path=self.data_dir / "meta_log_1.txt",
        )
        self.follower = Node(
            node_id=2,
            version=follower_version,
            binary=BINARIES[follower_version],
            raft_dir=self.data_dir / "meta_2",
            log_path=self.data_dir / "meta_log_2.txt",
        )
        self._nodes = [self.leader, self.follower]

    @property
    def direction(self) -> str:
        """Compact label, e.g. `current→v260205.4.0`, used in test banners."""
        return f"{self.leader_version}→{self.follower_version}"

    def nodes(self) -> list[Node]:
        return list(self._nodes)

    def running_nodes(self) -> list[Node]:
        """The nodes whose process runs, in the order they were created."""
        return [n for n in self._nodes if n.process is not None]

    def write_methods(self) -> list[str]:
        """The write methods both versions of this context support."""
        return common_write_methods([self.leader_version, self.follower_version])

    def make_node(self, node_id: int, version: str, log_name: Optional[str] = None) -> Node:
        """Create a node of `version` whose raft dir is `meta_<node_id>`.

        A second node with the same `node_id` reopens the first one's raft
        dir; give it its own `log_name` so the first node's log survives.
        """
        node = Node(
            node_id=node_id,
            version=version,
            binary=BINARIES[version],
            raft_dir=self.data_dir / f"meta_{node_id}",
            log_path=self.data_dir / (log_name or f"meta_log_{node_id}.txt"),
        )
        self._nodes.append(node)
        return node

    def stop_all(self) -> None:
        for n in self.nodes():
            n.stop()
        time.sleep(1)

    def cleanup(self) -> None:
        for n in self.nodes():
            n.stop()
        if self.data_dir.exists():
            shutil.rmtree(self.data_dir)


# --- export parsing & comparison helpers (file-level, context-independent) ---

def puts_of_cmd(cmd: dict) -> list[tuple[str, str]]:
    """The `(key, value)` pairs a logged command writes, for the commands
    that `WRITE_METHODS` produce.

    - `Transaction` (protobuf `TxnRequest`): `Put` ops in `if_then`.
    - `UpsertKV`: a single key; `value` is `{"Update": <bytes>}`.
    - `KvTransaction`: `Put` operations of every branch, as
      `{"target": {"key": …}, "payload": {"value": <bytes>}}`.
    """
    puts: list[tuple[str, str]] = []

    txn = cmd.get("Transaction")
    if isinstance(txn, dict):
        for op in txn.get("if_then", []):
            put = (op.get("request") or {}).get("Put")
            if put:
                puts.append((put["key"], bytes(put["value"]).decode("utf-8")))

    upsert = cmd.get("UpsertKV")
    if isinstance(upsert, dict):
        update = upsert.get("value")
        if isinstance(update, dict) and "Update" in update:
            puts.append((upsert["key"], bytes(update["Update"]).decode("utf-8")))

    kv_txn = cmd.get("KvTransaction")
    if isinstance(kv_txn, dict):
        for branch in kv_txn.get("branches", []):
            for op in branch.get("operations", []):
                put = op.get("Put") if isinstance(op, dict) else None
                if put:
                    value = bytes(put["payload"]["value"]).decode("utf-8")
                    puts.append((put["target"]["key"], value))

    return puts


def parse_kv_state(export_path: Path, raft_log: bool = True) -> dict[str, str]:
    """Reconstruct the KV state machine view from an export.

    An export has two sections that together cover every write a node has
    seen:

      - `state_machine/0` lines: `GenericKV` entries, materialized from the
        persisted snapshot. Covers writes that fell into the latest snapshot.
      - `raft_log` lines: `LogEntry` commands still present in the raft log
        store; `puts_of_cmd()` reads the writes of each `Normal` payload.
        Covers writes after the latest snapshot (and any unpurged earlier
        ones).

    Reading only `state_machine` would miss post-snapshot writes; reading only
    `raft_log` would miss writes from before any logs were purged. The union
    holds every key the running state machine holds, with its value.
    `raft_log=False` reads only the snapshot, for a test that needs to know
    what the state machine itself holds.

    Removals are not applied: a key that was deleted or expired after the
    snapshot keeps its value here, so compare this view one way only, as
    `assert_kv_present()` does. Every write of a key carries the same value,
    so the order between sections doesn't matter.
    """
    result: dict[str, str] = {}

    with open(export_path) as f:
        for line in f:
            entry = json.loads(line)
            if not isinstance(entry, list) or len(entry) != 2:
                continue
            domain, payload = entry
            if not isinstance(payload, dict):
                continue

            # Persisted-snapshot section.
            if domain.startswith("state_machine") and "GenericKV" in payload:
                kv = payload["GenericKV"]
                result[kv["key"]] = bytes(kv["value"]["data"]).decode("utf-8")
                continue

            # Raft log section. Payloads can also be `"Blank"` (string) or
            # `{"Membership": ...}`, which we skip without further parsing.
            if raft_log and domain == "raft_log" and "LogEntry" in payload:
                inner = payload["LogEntry"].get("payload")
                if not isinstance(inner, dict):
                    continue
                normal = inner.get("Normal")
                if not isinstance(normal, dict):
                    continue
                for key, value in puts_of_cmd(normal.get("cmd", {})):
                    result[key] = value
    return result


def assert_kv_present(
    export_path: Path,
    expected: dict[str, str],
    raft_log: bool = True,
) -> None:
    """Assert every (key, value) in `expected` is present in the export.

    The check is one-way: the export may contain additional keys (raft
    bookkeeping, etc.); but every expected key must be present with the exact
    expected value. On mismatch the error lists missing keys and value
    mismatches separately. `raft_log=False` looks only at the snapshot; see
    `parse_kv_state()`.
    """
    actual = parse_kv_state(export_path, raft_log=raft_log)
    missing = [k for k in expected if k not in actual]
    wrong = [
        (k, expected[k], actual[k])
        for k in expected
        if k in actual and actual[k] != expected[k]
    ]
    if missing or wrong:
        raise AssertionError(
            f"Export {export_path} content mismatch:\n"
            f"  missing keys: {missing}\n"
            f"  value mismatches: {wrong}\n"
            f"  actual keys present: {sorted(actual.keys())}"
        )
    where = "" if raft_log else " in the snapshot"
    step(
        "verify",
        f"{export_path.name}: {len(expected)}/{len(expected)} expected keys present{where} ✓",
    )


def assert_read(
    what: str,
    got: dict[str, Optional[str]],
    want: dict[str, Optional[str]],
) -> None:
    """Assert that a read returned exactly the records of `want`.

    Unlike `assert_kv_present()`, the check goes both ways: a key the read
    must not return, such as a removed one, fails it too.
    """
    missing = sorted(k for k in want if k not in got)
    unexpected = sorted(k for k in got if k not in want)
    wrong = [(k, want[k], got[k]) for k in sorted(want) if k in got and got[k] != want[k]]
    if missing or unexpected or wrong:
        raise AssertionError(
            f"{what} mismatch:\n"
            f"  missing keys: {missing}\n"
            f"  unexpected keys: {unexpected}\n"
            f"  value mismatches (key, want, got): {wrong}"
        )
    step("verify", f"{what}: {len(want)} records as written ✓")


def check_forwarded_reads(node: Node, fed: Fed) -> None:
    """Read everything `fed` wrote through `node`, with each request of
    `KvReadV1`.

    `node` is not the leader, so it forwards each request to the leader
    through `RaftService.KvReadV1`, and passes back the records the leader
    streams: the two versions must agree on both. A removed key reads as no
    record: `get` and `mget` return it with None, and `list` leaves it out.
    """
    if not fed.values or not fed.removed:
        raise ValueError("a forwarded read needs a key that exists and one that was removed")

    keys = sorted(fed.values) + sorted(fed.removed)
    want = {k: fed.values.get(k) for k in keys}

    assert_read(f"{node.role} mget", node.read("mget", keys), want)
    assert_read(f"{node.role} list", node.read("list", [KEY_PREFIX]), dict(fed.values))
    for key in [min(fed.values), min(fed.removed)]:
        assert_read(f"{node.role} get {key}", node.read("get", [key]), {key: want[key]})


def read_snapshot_section(export_path: Path) -> tuple[dict[str, dict], dict[str, list[tuple[int, int]]]]:
    """Read the records and the expire index of an export's snapshot section.

    Returns `{key: record}`, where a record is `{"seq", "meta", "data"}`,
    and `{key: [(time_ms, seq), …]}`, the expire-index entries of each key.
    """
    records: dict[str, dict] = {}
    index: dict[str, list[tuple[int, int]]] = {}

    with open(export_path) as f:
        for line in f:
            entry = json.loads(line)
            if not isinstance(entry, list) or len(entry) != 2:
                continue
            domain, payload = entry
            if not domain.startswith("state_machine") or not isinstance(payload, dict):
                continue
            if "GenericKV" in payload:
                kv = payload["GenericKV"]
                records[kv["key"]] = kv["value"]
            elif "Expire" in payload:
                exp = payload["Expire"]
                pointer = (exp["key"]["time_ms"], exp["key"]["seq"])
                index.setdefault(exp["value"]["key"], []).append(pointer)
    return records, index


def assert_removed(export_path: Path, fed: Fed) -> None:
    """Assert the snapshot section of an export holds neither a record nor an
    expire-index entry of any key in `fed.removed`.

    At least one key must have been removed, so the check cannot pass when
    a test removed nothing.
    """
    if not fed.removed:
        raise AssertionError(f"Export {export_path}: no key was removed, nothing to check")
    records, index = read_snapshot_section(export_path)
    left = sorted(k for k in fed.removed if k in records or k in index)
    if left:
        raise AssertionError(
            f"Export {export_path} still holds removed keys:\n  "
            + "\n  ".join(f"{k}: record={records.get(k)} index={index.get(k)}" for k in left)
        )
    step("verify", f"{export_path.name}: {len(fed.removed)} removed keys gone from the snapshot ✓")


def assert_expiration(export_path: Path, fed: Fed) -> None:
    """Assert the snapshot section of an export keeps the expiration of the
    keys in `fed`.

    A key in `fed.ttl_keys` was written with `WRITE_TTL_MS`. Its record must
    carry `expire_at`, `WRITE_TTL_MS` after its `proposed_at_ms`, and the
    expire index must hold exactly one entry for it, at that time and with
    the record's seq. Any other key must have neither. A key that is only in
    the raft log section yet is skipped. At least one key with a TTL must be
    checked, so the check cannot pass on an export that holds none.
    """
    keys = fed.values.keys()
    ttl_keys = fed.ttl_keys
    records, index = read_snapshot_section(export_path)

    errors: list[str] = []
    checked = 0
    checked_ttl = 0
    for key in keys:
        record = records.get(key)
        if record is None:
            continue
        checked += 1
        meta = record.get("meta") or {}
        expire_at = meta.get("expire_at")
        pointers = index.get(key, [])

        if key not in ttl_keys:
            if expire_at is not None or pointers:
                errors.append(f"{key}: no TTL written, but expire_at={expire_at} index={pointers}")
            continue

        checked_ttl += 1
        if expire_at is None:
            errors.append(f"{key}: written with a TTL, but the record has no expire_at")
            continue
        # `expire_at` is in seconds when it is at most 100_000_000_000.
        expire_ms = expire_at if expire_at > 100_000_000_000 else expire_at * 1000
        proposed_at_ms = meta.get("proposed_at_ms")
        if proposed_at_ms is not None and expire_ms - proposed_at_ms != WRITE_TTL_MS:
            errors.append(
                f"{key}: expire_at={expire_at} is not {WRITE_TTL_MS} ms after "
                f"proposed_at_ms={proposed_at_ms}"
            )
        if pointers != [(expire_ms, record["seq"])]:
            errors.append(
                f"{key}: expire index {pointers} does not point at "
                f"(time_ms={expire_ms}, seq={record['seq']})"
            )

    if checked_ttl == 0:
        errors.append("no key written with a TTL is in the snapshot")
    if errors:
        raise AssertionError(
            f"Export {export_path} expiration mismatch:\n  " + "\n  ".join(errors)
        )
    step(
        "verify",
        f"{export_path.name}: expiration of {checked} keys in the snapshot "
        f"({checked_ttl} with TTL) ✓",
    )


def filter_and_sort(
    input_file: Path,
    output_file: Path,
    include: Optional[str] = None,
    exclude: Optional[list[str]] = None,
    transform=None,
) -> None:
    """Filter, transform, and sort lines from input_file."""
    lines = []
    with open(input_file, "r") as f:
        for line in f:
            if include and include not in line:
                continue
            if exclude and any(pattern in line for pattern in exclude):
                continue
            if transform:
                line = transform(line)
            lines.append(line)

    with open(output_file, "w") as f:
        f.writelines(sorted(lines))


def diff_files(file1: Path, file2: Path) -> None:
    """Compare files and raise if different."""
    result = subprocess.run(["diff", str(file1), str(file2)], capture_output=True, text=True)
    if result.returncode != 0:
        print(result.stdout[:2000])
        raise AssertionError(f"Files differ: {file1} vs {file2}")
    step("verify", f"{file1.name} vs {file2.name}: identical ✓")


def format_cluster_status(status_by_node: dict[int, dict]) -> str:
    parts = []
    for node_id in sorted(status_by_node):
        s = status_by_node[node_id]
        leader = s["current_leader"] if s["current_leader"] is not None else "-"
        applied = s["last_applied_index"] if s["last_applied_index"] is not None else "-"
        parts.append(
            f"n{node_id}:{s['state']}/term={s['current_term']}/"
            f"leader={leader}/applied={applied}"
        )
    return ", ".join(parts)


def wait_cluster_status(
    nodes: list[Node],
    predicate: Callable[[dict[int, dict]], bool],
    desc: str,
    timeout: int = 60,
) -> dict[int, dict]:
    """Poll status from several nodes until a cluster-level predicate holds."""
    step("cluster", f"wait: {desc}")
    deadline = time.time() + timeout
    last: dict[int, dict] = {}
    while time.time() < deadline:
        current: dict[int, dict] = {}
        for node in nodes:
            try:
                current[node.node_id] = node.get_status()
            except (urllib.error.URLError, ConnectionError, json.JSONDecodeError):
                pass
        if current:
            last = current
        if predicate(current):
            detail(format_cluster_status(current))
            return current
        time.sleep(0.2)
    raise TimeoutError(
        f"cluster timeout after {timeout}s waiting for: {desc}; "
        f"last status: {last}"
    )


def compare_state_machines(exports: list[Path]) -> None:
    """Assert that the `state_machine` sections of `exports` are identical,
    and that none is empty.

    An empty section means the node has no snapshot, and two empty sections
    would compare equal although they show nothing.
    """
    def transform(line):
        line = re.sub(r',?"proposed_at_ms":\d+', "", line)
        line = re.sub(r',?"expire_at":null', "", line)
        line = re.sub(r',?"meta":\{\}', "", line)
        line = re.sub(r',?"meta":null', "", line)
        return line

    filtered: list[Path] = []
    for raw in exports:
        out = raw.parent / f"{raw.stem}-filtered"
        filter_and_sort(raw, out, include="state_machine", exclude=["DataHeader"], transform=transform)
        if out.stat().st_size == 0:
            raise AssertionError(f"Export {raw} has an empty state_machine section")
        filtered.append(out)

    for other in filtered[1:]:
        diff_files(filtered[0], other)


def snapshot_every_node(nodes: list[Node]) -> int:
    """Have every node build a snapshot of its state machine, all at the same
    log index. Returns that index.

    It first waits until every node applied the same index, so that the
    snapshots cover the same log entries.
    """
    applied = wait_cluster_status(
        nodes,
        lambda ss: len(ss) == len(nodes)
        and len({s["last_applied_index"] for s in ss.values()}) == 1,
        "every node applied the same log index",
    )
    index = next(iter(applied.values()))["last_applied_index"] or 0

    for node in nodes:
        node.trigger_snapshot()
    wait_cluster_status(
        nodes,
        lambda ss: len(ss) == len(nodes)
        and len({s["snapshot_index"] for s in ss.values()}) == 1
        and all((s["snapshot_index"] or 0) >= index for s in ss.values()),
        f"every node built a snapshot at index {index}",
    )
    return index


def check_final_state(nodes: list[Node], data_dir: Path, fed: Fed) -> None:
    """Assert that every node in `nodes` holds what the test wrote, and the
    same state machine as the others.

    1. Export each node. The export reads two sources: the node's snapshot,
       as the `state_machine` section, and the raft log entries not yet
       purged, as the `raft_log` section. Every key of `fed` must be in one
       of them, as the node decodes them.
    2. Have every node build a snapshot at the same log index; see
       `snapshot_every_node()`. Without it, the `state_machine` section
       misses what a node applied from its log, and is empty on a node that
       never had a snapshot.
    3. Export each node again. Every key must be in the `state_machine`
       section with its value and its expiration (`assert_expiration()`),
       no removed key may be there (`assert_removed()`), and that section
       must be identical on every node (`compare_state_machines()`). Each
       node built its state machine from what it received, as log entries
       or a snapshot, so this compares what each version applied.
    """
    for node in nodes:
        raw = data_dir / f"node{node.node_id}-raw"
        node.export(raw)
        assert_kv_present(raw, fed.values)

    snapshot_every_node(nodes)

    exports: list[Path] = []
    for node in nodes:
        applied = data_dir / f"node{node.node_id}-applied"
        node.export(applied)
        assert_kv_present(applied, fed.values, raft_log=False)
        assert_expiration(applied, fed)
        assert_removed(applied, fed)
        exports.append(applied)
    compare_state_machines(exports)


class TestCase:
    """Base class for cross-version raft compatibility tests.

    The subclass's class name is the test's canonical identifier — used as
    the source-code symbol, the CLI selector (`--test <ClassName>`), and the
    base of the title in the run output. The actual run banner appends the
    direction (e.g. `SnapshotReplication[old→new]`) so each direction is
    visually distinct in the log while still being addressable as a single
    test class on the CLI.

    Subclasses implement `run(ctx)` to return what was fed during the test;
    the framework's `execute()` wraps each run with cleanup, the checks of
    `check_final_state()` on every node still running, and a PASSED banner.
    """

    @classmethod
    def name(cls) -> str:
        return cls.__name__

    def label(self, ctx: TestContext) -> str:
        """Display label including direction, e.g. `SnapshotReplication[old→new]`."""
        return f"{self.name()}[{ctx.direction}]"

    def run(self, ctx: TestContext) -> Fed:
        raise NotImplementedError

    def execute(self, ctx: TestContext) -> None:
        hr(f"TEST: {self.label(ctx)}")
        ctx.cleanup()
        ctx.data_dir.mkdir(parents=True)
        fed = self.run(ctx)
        check_final_state(ctx.running_nodes(), ctx.data_dir, fed)
        ctx.stop_all()
        banner(f"PASSED: {self.label(ctx)}")


class SnapshotReplication(TestCase):
    """Leader builds a snapshot; follower installs it via cross-version
    InstallSnapshot RPC.

    Test setup:
      1. Leader writes 10 KV pairs.
      2. Leader triggers a snapshot covering those 10 writes.
      3. Leader writes 10 more KV pairs (these stay in the raft log,
         post-snapshot).
      4. Follower joins.

    What proves the snapshot was actually transferred (vs. caught up via log
    replay only): on the follower we expect `0 < snapshot_index <
    last_applied_index`. The snapshot covers earlier state (the first 10
    writes); the post-snapshot logs (10–19) replicate via AppendEntries on
    top. A follower that reached its current state by log replay alone would
    have `snapshot_index = None`. A follower that built a snapshot locally
    after replicating everything would have `snapshot_index ≈
    last_applied_index`. Only InstallSnapshot followed by AppendEntries
    produces the strict inequality.

    `--max-applied-log-to-keep 0` lets the leader purge its post-snapshot
    logs once safe, so the follower has no choice but to use InstallSnapshot
    for the pre-snapshot range. This assertion is the test's load-bearing
    cross-version check — do not weaken it without replacing the proof.

    Run in both directions so InstallSnapshot is exercised with each version
    on each side: old→new tests new-version reading old-version's snapshot
    payload; new→old tests old-version reading new-version's payload.
    """

    def run(self, ctx: TestContext) -> Fed:
        ctx.leader.start(["--single"])
        # Confirm the leader is up as the sole voter and is itself the leader.
        ctx.leader.wait_status(
            lambda s: s["state"] == "Leader"
            and s["current_leader"] == 1
            and s["voters"] == [1],
            "leader is up as a single-voter cluster",
        )

        fed = ctx.leader.feed_data(range(0, 10), ctx.write_methods())

        ctx.leader.trigger_snapshot()
        # Block until the leader's state matches the precondition the snapshot
        # transfer test depends on: a snapshot exists, post-snapshot logs are
        # applied on top, and old logs were purged (`--max-applied-log-to-keep
        # 0` plus the snapshot make `purged_index >= snapshot_index`). If any
        # of these fail, the follower can catch up via log replay alone and
        # the cross-version InstallSnapshot path is never exercised.
        fed.update(ctx.leader.feed_data(range(10, 20), ctx.write_methods()))
        ctx.leader.wait_status(
            lambda s: (s["snapshot_index"] or 0) > 0
            and (s["last_applied_index"] or 0) > (s["snapshot_index"] or 0)
            and (s["purged_index"] or 0) >= (s["snapshot_index"] or 0),
            "leader has snapshot, post-snapshot logs applied, old logs purged",
        )

        ctx.follower.start(["--join", ctx.leader.raft_addr])
        ctx.follower.wait_status(
            lambda s: sorted(s["voters"]) == [1, 2],
            "follower joined cluster as voter",
        )
        # Strict-inequality proof of cross-version snapshot transfer:
        # snapshot covers an earlier index, post-snapshot logs replicated
        # on top. See class docstring for the failure modes this rules out.
        ctx.follower.wait_status(
            lambda s: (s["snapshot_index"] or 0) > 0
            and (s["last_applied_index"] or 0) > (s["snapshot_index"] or 0),
            "follower received snapshot via InstallSnapshot, "
            "with later logs applied on top (snapshot_index < last_applied_index)",
        )
        return fed


class RestartReplication(TestCase):
    """Cross-version AppendEntries replication survives a full restart.

    Both nodes are stopped and restarted with their persistent state intact.
    On recovery the cluster must still replicate writes from leader to
    follower — exercising AppendEntries against state loaded from disk.
    Run in both directions so log decoding is exercised on each version.

    It then writes and reads through the follower, which forwards each
    request to the leader of the other version: the writes through
    `RaftService.Forward`, the reads through `RaftService.KvReadV1`. No other
    test sends a request to a node that is not the leader. A `transaction`
    write is left out when the follower is a release before
    `TXN_REPLY_RENAMED_IN` and the leader is not, since the follower cannot
    decode the leader's `Forward` reply.

    Note: a restarted leader of openraft 0.10, as current and v260629.12.0
    run, holds a new election, so with either as leader the restart triggers
    a cross-version RequestVote. A leader on an earlier openraft resumes
    leadership at the same term without one, by openraft's leader-continuity
    optimization. Forcing a vote in both directions with those versions needs
    leader transfer or a 3-node quorum-loss scenario.
    """

    def run(self, ctx: TestContext) -> Fed:
        ctx.leader.start(["--single"])
        ctx.follower.start(["--join", ctx.leader.raft_addr])
        ctx.follower.wait_status(
            lambda s: sorted(s["voters"]) == [1, 2] and s["current_leader"] is not None,
            "initial 2-voter cluster formed with a leader",
        )

        fed = ctx.leader.feed_data(range(0, 5), ctx.write_methods())
        pre_restart_applied = ctx.follower.wait_status(
            lambda s: (s["last_applied_index"] or 0) >= 5,
            "follower applied first 5 writes before restart",
        )["last_applied_index"]

        ctx.stop_all()

        ctx.leader.start(["--single"])
        ctx.follower.start(["--join", ctx.leader.raft_addr])
        # The follower reports the leader of before the restart until it
        # votes again, so only node 1 tells that it leads again: until then a
        # write to it fails with no known leader.
        ctx.leader.wait_status(
            lambda s: s["state"] == "Leader" and s["current_leader"] == 1,
            "node 1 leads again after restart",
        )
        ctx.follower.wait_status(
            lambda s: s["current_leader"] is not None
            and (s["last_applied_index"] or 0) >= pre_restart_applied,
            f"cluster recovered after restart with applied >= {pre_restart_applied}",
        )

        fed.update(ctx.leader.feed_data(range(5, 10), ctx.write_methods()))
        ctx.follower.wait_status(
            lambda s: (s["last_applied_index"] or 0) >= pre_restart_applied + 5,
            "follower received cross-version AppendEntries for post-restart writes",
        )

        # The follower forwards these writes and reads to the leader.
        forwarded = forwarded_write_methods(
            ctx.write_methods(), ctx.follower_version, ctx.leader_version
        )
        fed.update(ctx.follower.feed_data(range(10, 15), forwarded))
        check_forwarded_reads(ctx.follower, fed)
        return fed


class ElectionAfterLeaderLoss(TestCase):
    """A mixed-version 3-voter cluster elects a new leader after leader loss.

    The test only observes cluster state and KV convergence. It does not call
    or assert a vote RPC directly; successful post-failover writes require the
    two surviving nodes, one current and one old, to complete a cross-version
    election and then replicate new log entries. The final checks run on the
    two survivors.
    """

    def run(self, ctx: TestContext) -> Fed:
        third = ctx.make_node(3, ctx.leader_version)
        voters = [1, 2, 3]

        ctx.leader.start(["--single"])
        ctx.follower.start(["--join", ctx.leader.raft_addr])
        third.start(["--join", ctx.leader.raft_addr])

        formed = wait_cluster_status(
            [ctx.leader, ctx.follower, third],
            lambda ss: len(ss) == 3
            and all(sorted(s["voters"]) == voters for s in ss.values())
            and all(s["current_leader"] == 1 for s in ss.values()),
            "initial 3-voter mixed-version cluster formed",
        )
        initial_term = formed[1]["current_term"]

        fed = ctx.leader.feed_data(range(0, 5), ctx.write_methods())
        initial_applied = ctx.leader.wait_status(
            lambda s: (s["last_applied_index"] or 0) >= 5,
            "initial leader applied pre-failover writes",
        )["last_applied_index"]
        wait_cluster_status(
            [ctx.follower, third],
            lambda ss: len(ss) == 2
            and all((s["last_applied_index"] or 0) >= initial_applied for s in ss.values()),
            f"survivors replicated pre-failover writes up to {initial_applied}",
        )

        ctx.leader.stop()
        survivors = [ctx.follower, third]

        elected = wait_cluster_status(
            survivors,
            lambda ss: len(ss) == 2
            and any(
                s["state"] == "Leader"
                and s["current_leader"] == node_id
                and s["current_term"] > initial_term
                for node_id, s in ss.items()
            )
            and all(s["current_leader"] in [2, 3] for s in ss.values()),
            "surviving current/old voters elected a new leader",
            timeout=90,
        )
        new_leader_id = next(
            node_id
            for node_id, s in elected.items()
            if s["state"] == "Leader" and s["current_leader"] == node_id
        )
        new_leader = next(n for n in survivors if n.node_id == new_leader_id)

        fed.update(new_leader.feed_data(range(5, 10), ctx.write_methods()))
        post_failover_applied = new_leader.wait_status(
            lambda s: (s["last_applied_index"] or 0) >= initial_applied + 5,
            "new leader applied post-failover writes",
        )["last_applied_index"]
        wait_cluster_status(
            [n for n in survivors if n.node_id != new_leader_id],
            lambda ss: len(ss) == 1
            and all((s["last_applied_index"] or 0) >= post_failover_applied for s in ss.values()),
            f"remaining survivor replicated post-failover writes up to {post_failover_applied}",
        )

        return fed


class LaggedFollowerLogCatchup(TestCase):
    """A follower joins after many writes and catches up without a snapshot.

    This keeps the leader below the snapshot threshold and never triggers a
    snapshot manually. Therefore final KV convergence for the late follower is
    explained by historical AppendEntries log replay plus normal live
    replication after it joins.
    """

    def run(self, ctx: TestContext) -> Fed:
        ctx.leader.start(["--single"])
        ctx.leader.wait_status(
            lambda s: s["state"] == "Leader"
            and s["current_leader"] == 1
            and s["voters"] == [1],
            "leader is up as a single-voter cluster",
        )

        fed = ctx.leader.feed_data(range(0, 30), ctx.write_methods())
        leader_applied_before_join = ctx.leader.wait_status(
            lambda s: (s["last_applied_index"] or 0) >= 30
            and (s["snapshot_index"] or 0) == 0,
            "leader has pre-join writes in raft log without snapshot",
        )["last_applied_index"]

        ctx.follower.start(["--join", ctx.leader.raft_addr])
        ctx.follower.wait_status(
            lambda s: sorted(s["voters"]) == [1, 2]
            and (s["snapshot_index"] or 0) == 0
            and (s["last_applied_index"] or 0) >= leader_applied_before_join,
            "lagged follower replayed pre-join raft logs without snapshot",
        )

        fed.update(ctx.leader.feed_data(range(30, 40), ctx.write_methods()))
        leader_applied_after_join = ctx.leader.wait_status(
            lambda s: (s["last_applied_index"] or 0) >= leader_applied_before_join + 10
            and (s["snapshot_index"] or 0) == 0,
            "leader applied live writes after follower joined",
        )["last_applied_index"]
        ctx.follower.wait_status(
            lambda s: (s["snapshot_index"] or 0) == 0
            and (s["last_applied_index"] or 0) >= leader_applied_after_join,
            "follower received live AppendEntries after log catch-up",
        )
        return fed


class DataDirUpgrade(TestCase):
    """A data dir written by one version opens under the other.

    In `<old>→current` the old binary writes the data dir and the current
    binary opens it, as an upgrade does. In `current→<old>` the roles swap,
    as when an upgrade is rolled back.

    1. The first version runs node 1 as a single-voter cluster, writes 10
       keys, builds a snapshot, writes 10 more, and stops. With
       `--max-applied-log-to-keep 0` the data dir then holds a snapshot, the
       raft log after it, and the vote.
    2. The second version starts node 1 on the same raft dir. Before it
       writes anything, its export shows every key: the snapshot records
       and the log entries, as it decodes them from the first version's
       files. The snapshot records keep their expiration: see
       `assert_expiration()`.
    3. It writes 10 more keys. The final checks of `check_final_state()`
       have it build a snapshot of its own state machine. Finding every key
       in that snapshot, with its expiration, proves it also applied what it
       read: the first version's snapshot as the base, and its log entries
       on top.

    The other replication tests never hand one version's files to another:
    each node writes and reads only its own data dir.
    """

    def run(self, ctx: TestContext) -> Fed:
        methods = ctx.write_methods()

        writer = ctx.leader
        writer.start(["--single"])
        writer.wait_status(
            lambda s: s["state"] == "Leader"
            and s["current_leader"] == 1
            and s["voters"] == [1],
            "writer is up as a single-voter cluster",
        )

        fed = writer.feed_data(range(0, 10), methods)
        writer.trigger_snapshot()
        fed.update(writer.feed_data(range(10, 20), methods))
        written = writer.wait_status(
            lambda s: (s["snapshot_index"] or 0) > 0
            and (s["last_applied_index"] or 0) > (s["snapshot_index"] or 0)
            and (s["purged_index"] or 0) >= (s["snapshot_index"] or 0),
            "writer has a snapshot, and log entries after it",
        )["last_applied_index"]
        writer.stop()

        reader = ctx.make_node(1, ctx.follower_version, log_name="meta_log_1_reopened.txt")
        reader.start(["--single"])
        reader.wait_status(
            lambda s: s["state"] == "Leader"
            and s["current_leader"] == 1
            and (s["last_applied_index"] or 0) >= written,
            f"reopened node leads and applied >= {written}",
        )

        reader.export(ctx.data_dir / "node1-reopened")
        assert_kv_present(ctx.data_dir / "node1-reopened", fed.values)
        # The snapshot section here is the first version's snapshot, as the
        # second version decodes it.
        assert_expiration(ctx.data_dir / "node1-reopened", fed)
        assert_removed(ctx.data_dir / "node1-reopened", fed)

        fed.update(reader.feed_data(range(20, 30), methods))
        return fed


TESTS: list[TestCase] = [
    SnapshotReplication(),
    RestartReplication(),
    ElectionAfterLeaderLoss(),
    LaggedFollowerLogCatchup(),
    DataDirUpgrade(),
]


# Direction polarity. Each value resolves an old version into the
# `(leader_version, follower_version)` pair to use for that direction.
# Keeping this as a dict-of-callables (rather than a fixed pair table) lets
# us model "current vs every old version" without explicitly listing every
# combination.
DIRECTIONS: dict[str, Callable[[str], tuple[str, str]]] = {
    "current-to-old": lambda old: (CURRENT_VERSION, old),
    "old-to-current": lambda old: (old, CURRENT_VERSION),
}


def build_binaries(skip_build: bool) -> None:
    """Build every discovered compat workspace.

    Iterates `BINARIES` rather than a hardcoded list, so newly added
    `bin-v<tag>/` directories are picked up automatically.
    """
    if skip_build:
        step("build", "skipped")
        return

    for version, binary in BINARIES.items():
        # `binary` is `<crate_dir>/target/debug/databend-meta-compat`, so
        # the workspace root is three parents up.
        crate_dir = binary.parents[2]
        step("build", f"{version} ...")
        result = subprocess.run(
            ["cargo", "build", "--manifest-path", str(crate_dir / "Cargo.toml")],
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            print(result.stderr)
            raise RuntimeError(f"Failed to build {version}")
        step("build", f"{version} ✓")


def main():
    if not OLD_VERSIONS:
        raise RuntimeError(
            f"no old versions discovered under {SCRIPT_DIR}; expected at "
            f"least one `{BIN_DIR_PREFIX}v<tag>/` directory alongside "
            f"`{BIN_DIR_PREFIX}{CURRENT_VERSION}/`"
        )

    parser = argparse.ArgumentParser(description="E2E compat test for databend-meta")
    parser.add_argument("--skip-build", action="store_true", help="Skip cargo build step")
    parser.add_argument(
        "--test",
        choices=[t.name() for t in TESTS],
        help="Run only the specified test (default: run all)",
    )
    parser.add_argument(
        "--old-version",
        choices=OLD_VERSIONS,
        help=(
            "Restrict to one old version (default: all discovered "
            f"`{BIN_DIR_PREFIX}v*` directories: {OLD_VERSIONS})"
        ),
    )
    parser.add_argument(
        "--direction",
        choices=[*DIRECTIONS.keys(), "both"],
        default="both",
        help=(
            "Restrict which direction(s) to run. `current-to-old` puts the "
            "current build as leader and the old version as follower; "
            "`old-to-current` swaps. Default `both` runs each test in both "
            "directions."
        ),
    )
    parser.add_argument(
        "--keep-data",
        action="store_true",
        help=(
            "Don't delete the .test-data directory after the run; useful for "
            "post-mortem inspection of exports, raft dirs, and node logs. "
            "Note: each (test, old version, direction) tuple wipes data at "
            "its own start, so only the last run's data is preserved. Pair "
            "with --test, --old-version, and --direction to pin which run's "
            "artifacts are kept."
        ),
    )
    args = parser.parse_args()

    os.environ["RUST_BACKTRACE"] = "full"

    build_binaries(args.skip_build)

    selected_tests = (
        TESTS if args.test is None else [t for t in TESTS if t.name() == args.test]
    )
    selected_olds = (
        OLD_VERSIONS if args.old_version is None else [args.old_version]
    )
    selected_dirs = (
        list(DIRECTIONS.keys()) if args.direction == "both" else [args.direction]
    )

    # Test-major, then old-version-major ordering: each test sweeps every
    # old version, and within each old version both directions run before
    # moving on. Reads in the log as a coherent block per (test, old).
    last_ctx: Optional[TestContext] = None
    total = len(selected_tests) * len(selected_olds) * len(selected_dirs)

    try:
        for test in selected_tests:
            for old in selected_olds:
                for direction in selected_dirs:
                    leader_v, follower_v = DIRECTIONS[direction](old)
                    ctx = TestContext(leader_v, follower_v)
                    last_ctx = ctx
                    test.execute(ctx)
        hr(f"ALL TESTS PASSED ({total}/{total})")
    finally:
        # `stop_all` always runs so we don't leak processes; data wipe is
        # gated on --keep-data so failures or explicit requests can be
        # inspected after the run.
        if last_ctx is not None:
            last_ctx.stop_all()
            if args.keep_data:
                banner(f"test data preserved at {last_ctx.data_dir}")
            else:
                last_ctx.cleanup()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        banner("INTERRUPTED")
        sys.exit(1)
    except Exception as e:
        banner(f"FAILED: {e}")
        sys.exit(1)
