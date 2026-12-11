# Raft Protocol Backward Compatibility Test

Verifies that the working source tree (`bin-current`) stays
**raft-protocol-compatible** with one or more pinned released versions
(`bin-v<TAG>`): the wire formats for `RequestVote`, `AppendEntries`,
`InstallSnapshot`, the persisted on-disk raft log, and the on-disk
state-machine snapshot must all interoperate across versions. Each pair
runs **in both directions** — either version may be leader, with the other
as follower — to catch forward- and backward-compatibility regressions that
single-version unit tests cannot detect.

## Run

```bash
make test-raft-protocol-compat                               # build + run full matrix
make raft-protocol-compat-build                              # build only

python3 test_meta_meta.py --skip-build                       # run without rebuild
python3 test_meta_meta.py --test SnapshotReplication          # one test, all old versions
python3 test_meta_meta.py --test RestartReplication
python3 test_meta_meta.py --test ElectionAfterLeaderLoss
python3 test_meta_meta.py --test LaggedFollowerLogCatchup
python3 test_meta_meta.py --test DataDirUpgrade
python3 test_meta_meta.py --old-version v1.2.873              # one old version, both directions
python3 test_meta_meta.py --old-version v260205.4.0
python3 test_meta_meta.py --old-version v260629.7.0              # last openraft alpha.29 release
python3 test_meta_meta.py --old-version v260629.12.0             # openraft 0.10.1, as current
python3 test_meta_meta.py --direction current-to-old          # current is leader
python3 test_meta_meta.py --direction old-to-current          # old version is leader
python3 test_meta_meta.py --keep-data                         # preserve .test-data
```

Each test is a `TestCase` subclass; the class name is the canonical
identifier used by `--test`, in the run banner, and in source. A full
run produces `2 × len(OLD_VERSIONS) × len(TESTS)` outcomes; the banner
appends a `[leader→follower]` direction tag, e.g.
`SnapshotReplication[current→v260205.4.0]` and
`SnapshotReplication[v260205.4.0→current]`.

### Before pushing a change to this suite

CI's `raft-protocol-compat` job builds every binary and runs the full
matrix, so a local run only needs to catch mistakes early. In this
directory, build only `bin-current` and `bin-v1.2.873`, then run every
test against the oldest version, in both directions, and the unit tests
of the checks:

```bash
cargo build --manifest-path bin-current/Cargo.toml
cargo build --manifest-path bin-v1.2.873/Cargo.toml
python3 test_meta_meta.py --skip-build --old-version v1.2.873
python3 -m unittest test_checks
```

In a fresh checkout this takes about 2 minutes, against about 11 for
`make test-raft-protocol-compat`. v1.2.873 does not support
`kv-transaction`, so for a change to that write method, also build
`bin-v260629.12.0` and run `--old-version v260629.12.0`. For a change to
a `bin-*/src/main.rs`, also run `cargo fmt -- --check` and
`cargo clippy -- -D warnings` with that shim's `--manifest-path`, as
`make raft-protocol-compat-lint` does.

## Structure

```
crates/tests/raft-protocol-compat/
├── bin-current/         # standalone workspace, path deps on the working source tree
├── bin-v1.2.873/        # standalone workspace, git deps pinned to v1.2.873
├── bin-v260205.4.0/     # standalone workspace, git deps pinned to v260205.4.0
├── bin-v260629.7.0/     # standalone workspace, git deps pinned to v260629.7.0
├── bin-v260629.12.0/    # standalone workspace, git deps pinned to v260629.12.0
├── bin-v<TAG>/          # add more old versions by creating directories here
├── test_checks.py       # unit tests of the orchestrator's checks
└── test_meta_meta.py    # orchestrator (auto-discovers bin-current + bin-v*)
```

Every binary exposes the same CLI (`serve`, `upsert`, `write-methods`,
`export`, `read`) and an admin HTTP server with `GET /v1/ctrl/status`
returning a stable JSON view of `RaftMetrics` (`current_term`,
`last_applied_index`, `snapshot_index`, `voters`, …) so the orchestrator
can wait for specific raft events instead of sleeping. `/v1/ctrl/status` lives on **every**
binary — it is what lets the orchestrator drive the test from either end,
regardless of which version is leader.

Each `main.rs` is independent, so divergent APIs across versions are
handled by editing each file separately. Do not use `include!` to share a
shim implementation across version directories; re-create the file for the
target tag so API divergence stays local and reviewable. `bin-current`
always tracks the working tree; `bin-v<TAG>` files only need to match the
API as it existed at that tag.

## Tests

Each test runs once per `(old version, direction)` pair. In
`current→<old>`, node 1 starts with the current binary and node 2 starts
with the old binary; `<old>→current` swaps the assignment. Most tests use
that 2-node leader/follower shape. Tests that need quorum behavior may add
more voters, but they still verify compatibility through cluster state and
exported data rather than by asserting that a specific RPC endpoint was
called.

After the test body, every node still running goes through the same final
checks:

1. Export each node. An export reads the node's snapshot, as the
   `state_machine` section, and the raft log entries not yet purged, as the
   `raft_log` section. Every key written must be in one of them.
2. Wait until every node has applied the same log index, then have each
   build a snapshot at that index. The `state_machine` section comes only
   from the snapshot, so without this step it misses what a node applied
   from its raft log, and it is empty on a node that never had a snapshot.
3. Export each node again. Every key must be in the `state_machine` section
   with its value and its expiration: a key written with the TTL has
   `expire_at` one hour after its `proposed_at_ms` and one expire-index
   entry at that time and its seq, and any other key has neither. No key
   that was deleted or expired may have a record or an expire-index entry
   there. The section must be identical on every node, and not empty. Each
   node built it from what it received, so this compares the state that
   each version applied, including seqs and system data.

`test_checks.py` holds unit tests of these checks, run on small
hand-written exports: each check must fail on an export that breaks it.
`make raft-protocol-compat-lint` runs them.

Every write goes through `upsert --via <method>`, and the tests rotate
through the methods that both versions support, as `write-methods` lists
them. Each method is a different client RPC, and so a different raft log
command:

| `--via` | Client RPC | Raft log command | Versions |
|---|---|---|---|
| `transaction` | `Transaction` | `Cmd::Transaction` | all |
| `kv-api` | legacy JSON `KvApi` | `Cmd::UpsertKV` | all |
| `kv-transaction` | `KvTransaction` | `Cmd::KvTransaction` | since 260312.0.0 |

Every other round through the methods sets a one-hour TTL, so records with
and without expiration metadata, and the expire index, cross versions too.

After its writes, every feed removes 2 of each 5 keys, through the method
that wrote the key. It rewrites one with a 1 ms TTL, so that it expires,
waits 2 ms, and then deletes the other with `upsert --delete`. Every node
removes expired records before it applies a log entry, so the delete,
proposed after the TTL has passed, removes the expired record on every
node: both versions must clean up expired records and their expire-index
entries the same way.

**`SnapshotReplication`** — leader builds a snapshot; follower installs
it via cross-version InstallSnapshot RPC.

1. Start leader; feed 10 KV pairs.
2. Trigger snapshot on leader; feed 10 more.
3. Start follower (`--join`).
4. Wait for `voters == [1, 2]` and the strict inequality
   `0 < snapshot_index < last_applied_index` on the follower.

`--max-applied-log-to-keep 0` lets the leader purge its pre-snapshot logs,
so the follower can only catch up via InstallSnapshot for that range. The
strict inequality proves both: a snapshot was actually transferred
(`snapshot_index > 0`) and post-snapshot AppendEntries replayed on top of
it (`last_applied_index > snapshot_index`). Running in both directions
exercises snapshot serialization both ways: each version must be able to
read the other version's on-disk snapshot format.

**`RestartReplication`** — cluster survives a full restart and continues
to replicate cross-version.

1. Start leader + follower; feed 5 KV pairs.
2. Stop both; restart both with the same data dirs.
3. Wait for the leader to lead again, and for follower's `last_applied_index`
   to match pre-restart value.
4. Feed 5 more; wait for follower to apply them.
5. Feed 5 more through the follower, with the write methods it forwards to
   the leader through `RaftService.Forward`: `transaction` and `kv-api`.
   A follower answers `KvTransaction` with the leader's address instead.
   `transaction` is left out when one version is older than 260312.0.0 and
   the other is not: since 260312.0.0 the `Forward` reply to it names the
   reply `KvTransactionReply`, which older versions call `TxnReply`, and
   neither side decodes the other's. This is a known bug.
6. Read every key back through the follower with `read --via mget`,
   `list` and `get`, which it forwards through `RaftService.KvReadV1`. Each
   read must return exactly what was written: a removed key has no record.

Steps 5 and 6 are the only cross-version check of `Forward` and of the
forwarded `KvReadV1`; every other test sends its requests to the leader.

A restarted leader of openraft 0.10, as current and v260629.12.0 run, holds
a new election, so with either as leader this restart triggers a
cross-version `RequestVote`. A leader on an earlier openraft resumes at the
same term without one, by openraft's leader-continuity optimization. A vote
test in both directions with those versions would need leader transfer or a
3-node quorum-loss scenario.

**`ElectionAfterLeaderLoss`** — a 3-voter mixed-version cluster elects a
new leader after the original leader is stopped.

1. Start leader, follower, and a third voter.
2. Write data and wait for the two non-leader voters to apply it.
3. Stop the original leader.
4. Wait for the two surviving voters, one current and one old, to elect a
   new leader with a higher term.
5. Write through the new leader and verify the remaining survivor applies
   the post-failover data.

This is the black-box compatibility check for cross-version `RequestVote`:
the test never calls or inspects the vote RPC directly, but a successful
post-failover write requires the surviving mixed-version quorum to complete
an election and then continue log replication.

**`LaggedFollowerLogCatchup`** — a follower joins after the leader has
already committed data, and catches up via raft log replay without a
snapshot.

1. Start a single leader.
2. Write enough data to create historical raft log entries, but do not
   trigger a snapshot.
3. Start the follower and wait for it to apply the leader's existing log.
4. Write more data and verify live replication still works.

The load-bearing assertion is `snapshot_index == 0` on both sides while the
follower reaches the leader's applied index. That distinguishes historical
AppendEntries log catch-up from snapshot installation. The final checks
build snapshots only after it.

**`DataDirUpgrade`** — a data dir written by one version opens under the
other. `<old>→current` is an upgrade; `current→<old>` is the downgrade that
rolling an upgrade back performs.

1. The first version runs node 1 alone: feed 10 keys, trigger a snapshot,
   feed 10 more, stop. The data dir holds a snapshot, the raft log after
   it, and the vote.
2. The second version starts node 1 on the same data dir, and must lead
   with at least the applied index the first version reached. Its export
   shows every key, as it decodes the first version's snapshot and log,
   the records in the first version's snapshot keep their expiration, and
   no removed key is in that snapshot.
3. Feed 10 more keys. The final checks have the second version build a
   snapshot; every key must be in it, which proves the second version
   applied the first version's snapshot and log entries, not only decoded
   them.

The other tests never hand one version's files to another: each node reads
only the data dir it wrote itself.

## Adding a new old version

The orchestrator auto-discovers any `bin-v*` directory, so adding a version
to the matrix is a standalone workspace creation:

```bash
cd crates/tests/raft-protocol-compat
mkdir -p bin-v<NEW_TAG>/src
$EDITOR bin-v<NEW_TAG>/Cargo.toml
$EDITOR bin-v<NEW_TAG>/src/main.rs
make test-raft-protocol-compat
```

`src/main.rs` must be a full independent file for that tag. Do not point it
at another version with `include!`; use existing shims only as reference
material when re-creating the new file.

Then add the new workspace to the CI cache scope so subsequent runs reuse
its target/: edit `.github/workflows/ci.yml`, find the
`raft-protocol-compat` job's `Swatinem/rust-cache` step, and append
`crates/tests/raft-protocol-compat/bin-v<NEW_TAG>` to the `workspaces:`
list. The job itself picks up the new directory automatically (it just
runs `make test-raft-protocol-compat`); only the cache scope needs the
explicit entry.

The version label in test output and CLI flags is taken from the directory
name with the `bin-` prefix stripped — keep the `v` prefix and dotted
version style so labels remain unambiguous (e.g. `v260308.5.0/2` in
`[v260308.5.0/2]`).

## Replacing the old version (single-version setups)

When there is exactly one `bin-v<TAG>` and you want to bump it instead of
adding a new entry, edit `Cargo.toml` in place to change the tag. If the
API at the new tag has diverged from the previous one, edit `src/main.rs`
to match. Optionally rename the directory so the on-disk name matches the
tag.
