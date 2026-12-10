# databend-meta

Standalone meta-service for [Databend](https://github.com/databendlabs/databend), built on [OpenRaft](https://github.com/databendlabs/openraft).

## Crates

| Crate | Description |
|-------|-------------|
| `service` | Meta service server |
| `client` | Client library for connecting to meta service |
| `types` | Shared types and data structures |
| `kvapi` | Key-value API abstraction |
| `raft-store` | Raft log and state machine storage |
| `sled-store` | Sled-based persistent storage |

## Docs

- [Compatibility](docs/README.md) — client-server, server-server and on-disk data compatibility.
- [Formats and their crates](docs/format-crates.md) — which crate defines the gRPC, raft, in-memory and storage formats.
- [Raft secret rollout](docs/raft-secret-rollout.md) — authenticating the raft port without downtime.
- [Admin API authentication rollout](docs/admin-auth-rollout.md) — authenticating the admin HTTP port without downtime.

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
