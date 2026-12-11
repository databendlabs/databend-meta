#!/usr/bin/env python3
"""Unit tests of the checks in `test_meta_meta.py`.

Each check runs on small hand-written exports, in the format the `export`
subcommand prints, and must fail on an export that breaks what it checks.
Run with `python3 -m unittest test_checks` in this directory, or
`make raft-protocol-compat-lint`.
"""

import contextlib
import io
import json
import tempfile
import time
import unittest
from pathlib import Path

import test_meta_meta as tmm

# The `proposed_at_ms` of a record in a real export.
P = 1_796_304_772_638
TTL = tmm.WRITE_TTL_MS


def record(key, value, seq, expire_at=None, proposed_at_ms=P):
    meta = {"proposed_at_ms": proposed_at_ms}
    if expire_at is not None:
        meta["expire_at"] = expire_at
    value = {"seq": seq, "meta": meta, "data": list(value.encode())}
    return ["state_machine/0", {"GenericKV": {"key": key, "value": value}}]


def ttl_record(key, value, seq):
    return record(key, value, seq, expire_at=P + TTL)


def expire(key, seq, time_ms=P + TTL):
    return ["state_machine/0", {"Expire": {"key": {"time_ms": time_ms, "seq": seq}, "value": {"seq": seq, "key": key}}}]


def sys_data(last_applied):
    return [
        ["state_machine/0", {"Sequences": {"key": "generic-kv", "value": 3}}],
        ["state_machine/0", {"StateMachineMeta": {"key": "LastApplied", "value": {"LogId": {"leader_id": {"term": 1, "node_id": 1}, "index": last_applied}}}}],
    ]


# Log entries as a real export prints them, one per write method.
LOG_TRANSACTION = '["raft_log",{"LogEntry":{"log_id":{"leader_id":{"term":1,"node_id":1},"index":4},"payload":{"Normal":{"time_ms":1796304772638,"cmd":{"Transaction":{"condition":[{"key":"k0","expected":2,"target":{"Seq":0}}],"if_then":[{"request":{"Put":{"key":"k0","value":[118,48],"prev_value":true,"expire_at":null}}}],"else_then":[{"request":{"Get":{"key":"k0"}}}]}}}}}}]'
LOG_UPSERT_KV = '["raft_log",{"LogEntry":{"log_id":{"leader_id":{"term":1,"node_id":1},"index":5},"payload":{"Normal":{"time_ms":1796304772660,"cmd":{"UpsertKV":{"key":"k1","seq":{"GE":0},"value":{"Update":[118,49]},"value_meta":null}}}}}}]'
LOG_KV_TRANSACTION = '["raft_log",{"LogEntry":{"log_id":{"leader_id":{"term":1,"node_id":1},"index":6},"payload":{"Normal":{"time_ms":1796304804755,"cmd":{"KvTransaction":{"branches":[{"predicate":{"And":[]},"operations":[{"Put":{"target":{"key":"k2","match_seq":null},"payload":{"value":[118,50],"expire_at_ms":null,"ttl_ms":null}}}]}]}}}}}}]'


class ExportTestCase(unittest.TestCase):
    """Writes exports to a temporary dir, and silences the checks' output."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        quiet = contextlib.redirect_stdout(io.StringIO())
        quiet.__enter__()
        self.addCleanup(quiet.__exit__, None, None, None)

    def export(self, name, entries):
        """Write `entries` as the lines of export `name`; a str is one line as is."""
        path = self.dir / name
        with open(path, "w") as f:
            for e in entries:
                f.write(e if isinstance(e, str) else json.dumps(e, separators=(",", ":")))
                f.write("\n")
        return path


class AssertExpirationTest(ExportTestCase):
    # `a` was written with the TTL, `b` without.
    FED = tmm.Fed(values={"a": "va", "b": "vb"}, ttl_keys={"a"})

    def check(self, *entries):
        tmm.assert_expiration(self.export("export", entries), self.FED)

    def test_passes_when_expiration_is_kept(self):
        self.check(ttl_record("a", "va", 7), expire("a", 7), record("b", "vb", 8))

    def test_fails_when_record_loses_expire_at(self):
        with self.assertRaises(AssertionError):
            self.check(record("a", "va", 7), expire("a", 7), record("b", "vb", 8))

    def test_fails_when_expire_at_is_not_the_ttl_after_proposal(self):
        with self.assertRaises(AssertionError):
            self.check(
                record("a", "va", 7, expire_at=P + TTL + 1),
                expire("a", 7, time_ms=P + TTL + 1),
                record("b", "vb", 8),
            )

    def test_fails_when_expire_index_entry_is_lost(self):
        with self.assertRaises(AssertionError):
            self.check(ttl_record("a", "va", 7), record("b", "vb", 8))

    def test_fails_when_expire_index_entry_has_another_seq(self):
        with self.assertRaises(AssertionError):
            self.check(ttl_record("a", "va", 7), expire("a", 6), record("b", "vb", 8))

    def test_fails_when_expire_index_entry_is_doubled(self):
        with self.assertRaises(AssertionError):
            self.check(ttl_record("a", "va", 7), expire("a", 7), expire("a", 7, time_ms=P), record("b", "vb", 8))

    def test_fails_when_record_without_ttl_gets_expire_at(self):
        with self.assertRaises(AssertionError):
            self.check(ttl_record("a", "va", 7), expire("a", 7), record("b", "vb", 8, expire_at=P + TTL))

    def test_fails_when_record_without_ttl_gets_index_entry(self):
        with self.assertRaises(AssertionError):
            self.check(ttl_record("a", "va", 7), expire("a", 7), record("b", "vb", 8), expire("b", 8))

    def test_skips_keys_only_in_raft_log(self):
        self.check(ttl_record("a", "va", 7), expire("a", 7), LOG_UPSERT_KV)

    def test_fails_when_no_record_with_ttl_is_checked(self):
        with self.assertRaises(AssertionError):
            self.check(record("b", "vb", 8))


class AssertKvPresentTest(ExportTestCase):
    def test_reads_snapshot_and_log_entries_of_each_write_method(self):
        path = self.export("export", [record("a", "va", 1), LOG_TRANSACTION, LOG_UPSERT_KV, LOG_KV_TRANSACTION])
        tmm.assert_kv_present(path, {"a": "va", "k0": "v0", "k1": "v1", "k2": "v2"})

    def test_snapshot_only_ignores_log_entries(self):
        path = self.export("export", [record("a", "va", 1), LOG_UPSERT_KV])
        tmm.assert_kv_present(path, {"a": "va"}, raft_log=False)
        with self.assertRaises(AssertionError):
            tmm.assert_kv_present(path, {"a": "va", "k1": "v1"}, raft_log=False)

    def test_fails_on_missing_key(self):
        path = self.export("export", [record("a", "va", 1)])
        with self.assertRaises(AssertionError):
            tmm.assert_kv_present(path, {"a": "va", "b": "vb"})

    def test_fails_on_wrong_value(self):
        path = self.export("export", [record("a", "va", 1)])
        with self.assertRaises(AssertionError):
            tmm.assert_kv_present(path, {"a": "vx"})


class CompareStateMachinesTest(ExportTestCase):
    STATE = [*sys_data(46), ttl_record("a", "va", 7), expire("a", 7), record("b", "vb", 8)]

    def compare(self, *nodes):
        tmm.compare_state_machines([self.export(f"node{i}", entries) for i, entries in enumerate(nodes)])

    def test_passes_on_same_state(self):
        # Line order, `proposed_at_ms` and the raft log may differ.
        other = [LOG_UPSERT_KV, record("b", "vb", 8, proposed_at_ms=P + 5), *reversed(self.STATE[:-1])]
        self.compare(self.STATE, other, self.STATE)

    def test_fails_on_another_value(self):
        with self.assertRaises(AssertionError):
            self.compare(self.STATE, [*self.STATE[:-1], record("b", "vx", 8)])

    def test_fails_on_another_seq(self):
        with self.assertRaises(AssertionError):
            self.compare(self.STATE, [*self.STATE[:-1], record("b", "vb", 9)])

    def test_fails_on_another_expiration(self):
        with self.assertRaises(AssertionError):
            self.compare(self.STATE, [*self.STATE[:-1], record("b", "vb", 8, expire_at=P + TTL)])

    def test_fails_on_missing_expire_index_entry(self):
        with self.assertRaises(AssertionError):
            self.compare(self.STATE, [*sys_data(46), ttl_record("a", "va", 7), record("b", "vb", 8)])

    def test_fails_on_other_system_data(self):
        with self.assertRaises(AssertionError):
            self.compare(self.STATE, [*sys_data(47), *self.STATE[2:]])

    def test_fails_on_extra_record(self):
        with self.assertRaises(AssertionError):
            self.compare(self.STATE, [*self.STATE, record("c", "vc", 9)])

    def test_fails_on_empty_sections(self):
        with self.assertRaises(AssertionError):
            self.compare([LOG_UPSERT_KV], [LOG_UPSERT_KV])


class AssertRemovedTest(ExportTestCase):
    # `a` stays; `c` was deleted or expired.
    FED = tmm.Fed(values={"a": "va"}, removed={"c"})

    def check(self, *entries):
        tmm.assert_removed(self.export("export", entries), self.FED)

    def test_passes_when_removed_key_is_gone(self):
        # A removed key may still be in the raft log section.
        self.check(record("a", "va", 7), LOG_UPSERT_KV.replace('"k1"', '"c"'))

    def test_fails_when_record_remains(self):
        with self.assertRaises(AssertionError):
            self.check(record("a", "va", 7), record("c", "vc", 9))

    def test_fails_when_expire_index_entry_remains(self):
        with self.assertRaises(AssertionError):
            self.check(record("a", "va", 7), expire("c", 9))

    def test_fails_when_nothing_was_removed(self):
        with self.assertRaises(AssertionError):
            tmm.assert_removed(self.export("export", [record("a", "va", 7)]), tmm.Fed(values={"a": "va"}))


class FakeLeader:
    """A node whose `read()` serves `records` as the leader does: `get` and
    `mget` return each key asked for, `list` only the keys that exist."""

    role = "current/2"

    def __init__(self, records):
        self.records = records
        self.reads = []

    def read(self, via, keys):
        self.reads.append(via)
        if via == "list":
            [prefix] = keys
            return {k: v for k, v in self.records.items() if k.startswith(prefix)}
        if via == "get":
            [_key] = keys
        return {k: self.records.get(k) for k in keys}


class CheckForwardedReadsTest(unittest.TestCase):
    # `test_key_1` stays; `test_key_4` was deleted or expired.
    FED = tmm.Fed(values={"test_key_1": "v1"}, removed={"test_key_4"})

    def check(self, records):
        leader = FakeLeader(records)
        with contextlib.redirect_stdout(io.StringIO()):
            tmm.check_forwarded_reads(leader, self.FED)
        return leader

    def test_passes_when_the_leader_serves_what_was_written(self):
        leader = self.check({"test_key_1": "v1"})
        self.assertEqual(leader.reads, ["mget", "list", "get", "get"])

    def test_fails_when_a_removed_key_has_a_record(self):
        with self.assertRaises(AssertionError):
            self.check({"test_key_1": "v1", "test_key_4": "v4"})

    def test_fails_when_a_written_key_is_missing(self):
        with self.assertRaises(AssertionError):
            self.check({})

    def test_fails_on_another_value(self):
        with self.assertRaises(AssertionError):
            self.check({"test_key_1": "v2"})

    def test_rejects_a_feed_without_a_removed_key(self):
        with self.assertRaises(ValueError):
            tmm.check_forwarded_reads(FakeLeader({}), tmm.Fed(values={"test_key_1": "v1"}))


class ForwardedWriteMethodsTest(unittest.TestCase):
    ALL = ["transaction", "kv-api", "kv-transaction"]

    TXN = ["transaction", "kv-api"]

    def test_leaves_out_kv_transaction(self):
        got = tmm.forwarded_write_methods(self.ALL, "current", "v260629.12.0")
        self.assertEqual(got, ["transaction", "kv-api"])

    def test_keeps_transaction_from_the_current_follower(self):
        for leader in ["v1.2.873", "v260205.4.0", "v260629.12.0", "current"]:
            got = tmm.forwarded_write_methods(self.TXN, "current", leader)
            self.assertEqual(got, ["transaction", "kv-api"], leader)

    def test_leaves_out_transaction_that_an_old_follower_cannot_decode(self):
        got = tmm.forwarded_write_methods(self.TXN, "v260205.4.0", "current")
        self.assertEqual(got, ["kv-api"])
        got = tmm.forwarded_write_methods(self.TXN, "v1.2.873", "v260312.0.0")
        self.assertEqual(got, ["kv-api"])

    def test_keeps_transaction_between_versions_on_one_side_of_the_rename(self):
        got = tmm.forwarded_write_methods(self.TXN, "v1.2.873", "v260205.4.0")
        self.assertEqual(got, ["transaction", "kv-api"])
        got = tmm.forwarded_write_methods(self.TXN, "v260629.12.0", "current")
        self.assertEqual(got, ["transaction", "kv-api"])


class AssertReadTest(unittest.TestCase):
    def setUp(self):
        quiet = contextlib.redirect_stdout(io.StringIO())
        quiet.__enter__()
        self.addCleanup(quiet.__exit__, None, None, None)

    def test_passes_on_the_same_records(self):
        tmm.assert_read("read", {"a": "va", "c": None}, {"a": "va", "c": None})

    def test_fails_on_an_unexpected_key(self):
        with self.assertRaises(AssertionError):
            tmm.assert_read("read", {"a": "va", "c": "vc"}, {"a": "va"})

    def test_fails_on_a_record_that_must_be_absent(self):
        with self.assertRaises(AssertionError):
            tmm.assert_read("read", {"c": "vc"}, {"c": None})


class FedTest(unittest.TestCase):
    def test_a_later_write_replaces_the_ttl(self):
        fed = tmm.Fed()
        fed.put("a", "v1", with_ttl=True)
        fed.put("b", "v1", with_ttl=False)
        later = tmm.Fed()
        later.put("a", "v2", with_ttl=False)
        later.put("b", "v2", with_ttl=True)
        fed.update(later)
        self.assertEqual(fed.values, {"a": "v2", "b": "v2"})
        self.assertEqual(fed.ttl_keys, {"b"})

    def test_removal_and_a_later_write(self):
        fed = tmm.Fed()
        fed.put("a", "v1", with_ttl=True)
        fed.put("b", "v1", with_ttl=False)
        later = tmm.Fed()
        later.put("b", "v2", with_ttl=False)
        later.remove("a")
        later.remove("b")
        fed.update(later)
        self.assertEqual((fed.values, fed.ttl_keys, fed.removed), ({}, set(), {"a", "b"}))

        again = tmm.Fed()
        again.put("a", "v3", with_ttl=False)
        fed.update(again)
        self.assertEqual((fed.values, fed.removed), ({"a": "v3"}, {"b"}))


class FeedDataTest(unittest.TestCase):
    """`Node.feed_data()` against a fake `upsert` that records each call."""

    def feed(self, indices):
        calls = []

        def upsert(key, value, via, ttl_ms=None):
            calls.append({"at": time.monotonic(), "key": key, "value": value, "ttl_ms": ttl_ms})

        node = tmm.Node(1, "current", Path("bin"), Path("raft"), Path("log"))
        node.upsert = upsert
        with contextlib.redirect_stdout(io.StringIO()):
            fed = node.feed_data(indices, ["transaction", "kv-api"])
        return fed, calls

    def test_deletes_start_after_the_rewrites_expire(self):
        fed, calls = self.feed(range(10))
        rewrites = [c for c in calls if c["ttl_ms"] == tmm.EXPIRE_TTL_MS]
        deletes = [c for c in calls if c["value"] is None]
        self.assertEqual([c["key"] for c in rewrites], ["test_key_3", "test_key_8"])
        self.assertEqual([c["key"] for c in deletes], ["test_key_4", "test_key_9"])
        self.assertEqual(calls[-4:], rewrites + deletes)
        # The leader stamps entries in whole milliseconds, so the first
        # delete must start more than `EXPIRE_TTL_MS` after the last rewrite.
        gap_ms = (deletes[0]["at"] - rewrites[-1]["at"]) * 1000
        self.assertGreaterEqual(gap_ms, tmm.EXPIRE_TTL_MS + 1)
        self.assertEqual(fed.removed, {"test_key_3", "test_key_4", "test_key_8", "test_key_9"})
        self.assertEqual(sorted(fed.values), [f"test_key_{i}" for i in (0, 1, 2, 5, 6, 7)])

    def test_rejects_expiring_keys_without_a_later_delete(self):
        with self.assertRaises(ValueError):
            self.feed(range(4))


if __name__ == "__main__":
    unittest.main()
