# Cascade Deletion Rollout

A cascade lets a key own other keys: when the owner is deleted or expires, the
server deletes every key bound to it in the same raft apply. This document is
how to turn cascades on in a running cluster.

## What the feature adds

Clients get three operations in `Transaction` and `KvTransaction`:

| Operation | Effect |
|:--------- |:------ |
| `EnableCascade(owner)` | Gives an existing key a cascade id, so it can own keys. |
| `PutCascadeKey(target, owner)` | Writes `target` and binds it to `owner`. |
| `PutSequential` with `owner` | Writes the generated key and binds it to `owner`. |

The server records each binding as a link key under `__fd_cascade/`, which
clients cannot write, and returns the two ids, `cascade_id` and
`owner_cascade_id`, in the `KvMeta` of replies and watch events.

## Why there is a switch

A node older than 261129.1.0 does not know these operations. It reads them as
another operation, for example `get("")`, so if one entered the raft log, that
node would apply something other than what the other nodes applied, and its
state machine would diverge with no error.

The operations are therefore off until the state-machine feature `cascade_key`
is enabled. While it is off, both transaction RPCs refuse every cascade
operation with `FailedPrecondition`, before proposing it, so none ever enters
the log. A node reads the switch from its own state machine, and sees it on
only after it applied the log entry that turned it on, so a node never proposes
a cascade operation before the switch is committed.

`cascade_key` is off by default, including after an upgrade.

## Rollout

1. **Move every key under `__fd_cascade/` to another prefix, before the
   upgrade.** From 261129.1.0 on, the server keeps this prefix for links:
   clients can no longer write or delete a key under it, and a `DeleteByPrefix`
   of `__fd_` or of the empty prefix fails, so split such a delete into
   narrower prefixes. Enabling the switch fails while a key under the prefix
   is not a link, since cleanup would take it for one and delete it, and after
   the upgrade no client can remove such a key.

2. **Upgrade every node** to a build of databend-meta 261129.1.0 or later,
   voters and learners. With the switch off, the new version refuses the
   cascade operations, and nodes of both versions replicate to each other.
   The order is free unless a release in between sets one, so read the upgrade
   notes of those releases: from a release before 260629.8.0, the first on a
   stable Openraft 0.10, upgrade the followers first and the leader last, as
   [upgrade-openraft-0.10.md](upgrade-openraft-0.10.md) explains.

3. **Check every node's version.** `binary_version` in `/v1/cluster/status` on
   a node's admin port is the version of the binary that embeds databend-meta,
   such as Databend's own version, not the version of databend-meta. Check that
   the binary each node runs is built on databend-meta 261129.1.0 or later. Do
   not go on while any member of the cluster runs an older one.

4. **Enable the switch on the leader:**

   ```bash
   curl "http://<leader-admin-addr>/v1/features/set?feature=cascade_key&enable=true"
   ```

   A follower answers `404` with "This node is not leader". The reply lists the
   enabled features, which now include `cascade_key`.

5. **Check that every node applied it:** `/v1/features/list` on each node lists
   `cascade_key` under `enabled`.

## After the switch is on

- **No older node may join.** The server does not refuse it, so this is an
  operating rule: a node added later, or rebuilt from a snapshot, must also run
  261129.1.0 or later.
- **Do not downgrade a node below 261129.1.0** once any cascade operation has
  been applied, even with the switch turned off again. An older node would
  misread the cascade operations in the log it replays, would not delete the
  targets of an owner that ends, and would drop both ids from the records it
  rewrites.
- **A restore from an export turns the switch off.** An export carries the
  cascades and their links but not the enabled state-machine features, so a
  cluster restored from one starts with `cascade_key` off. Enable it again as
  in step 4; the links of the restored cascades do not stop it.

## Turning the switch off

```bash
curl "http://<leader-admin-addr>/v1/features/set?feature=cascade_key&enable=false"
```

This only refuses new cascade operations. Cascades that exist still end by
their stored ids: deleting or expiring an owner still deletes its targets. It
does not make a downgrade safe. The switch can be turned on again later, while
cascades exist: once it was on, every key under `__fd_cascade/` is a link.

## Clients

The client refuses to send a cascade operation to a server older than
261129.1.0, with `FailedPrecondition`, without sending the request. It does not
require `cascade_key` of the server, so it still connects to every server from
260217.0.0 for all other requests.

| Server | A cascade operation gets |
|:------ |:------------------------ |
| older than 261129.1.0 | `FailedPrecondition` from the client |
| 261129.1.0 or later, switch off | `FailedPrecondition` from the server |
| 261129.1.0 or later, switch on | applied; an invalid one is `InvalidArgument` |

Through `ClientHandle`, both refusals arrive as
`MetaError::ClientError(MetaClientError::FailedPrecondition)`, which holds the
reason, so a caller can tell them from a broken connection.

## Expiry

An owner that expires reads as absent at once, but its targets are deleted by
the first raft log applied after the expiry, as every expired key is. Until a
write reaches the cluster, a client can still read the targets of an expired
owner.
