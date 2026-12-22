# databend-meta

Standalone meta-service for [Databend](https://github.com/databendlabs/databend), built on [OpenRaft](https://github.com/databendlabs/openraft).

## Crates

| Crate | Description |
|-------|-------------|
| `service` | Meta service server |
| `client` | Client library for connecting to meta service |
| `kvapi` | Key-value API abstraction |
| `types` | In-memory types of the server |
| `proto` | Protobuf messages of `MetaService` |
| `grpc-types` | JSON of `MetaService`, and the conversions of its protobufs |
| `raft-types` | What meta nodes send each other: raft protobufs and JSON |
| `storage-types` | What the server writes to disk |
| `raft-log` | WAL-backed raft log |
| `state-machine` | Replicated state machine over the leveled store |
| `sled-store` | Legacy sled storage, read when upgrading older data |

[Formats and their crates](docs/format-crates.md) tells which crate defines
each format.

## Docs

- [Compatibility](docs/README.md) — client-server, server-server and on-disk data compatibility.
- [Formats and their crates](docs/format-crates.md) — which crate defines the gRPC, raft, in-memory and storage formats.
- [Raft secret rollout](docs/raft-secret-rollout.md) — authenticating the raft port without downtime.
- [Admin API authentication rollout](docs/admin-auth-rollout.md) — authenticating the admin HTTP port without downtime.
- [Cascade deletion rollout](docs/cascade-rollout.md) — enabling cascade operations in a running cluster.

## Build

```bash
# Install dev tools
make setup

# Build
make build

# Run tests
make test

# Lint
make lint
```

## License

Apache-2.0
