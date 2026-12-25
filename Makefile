CARGO_TARGET_DIR ?= $(CURDIR)/target

.PHONY: all setup fmt lint build build-release check test unit-test miri coverage coverage-html clean doc doc-open compat-history raft-protocol-compat-lint raft-protocol-compat-build test-raft-protocol-compat proto-deps-lint client-server-deps-lint

all: lint test

# Setup dev toolchain
setup:
	rustup component add rustfmt clippy
	cargo install taplo-cli --locked
	cargo install typos-cli --locked
	cargo install cargo-machete --locked
	cargo install cargo-nextest --locked
	cargo install cargo-llvm-cov --locked

# Formatting
fmt:
	cargo fmt --all
	taplo fmt

# Linting
lint: fmt compat-history raft-protocol-compat-lint proto-deps-lint client-server-deps-lint
	cargo clippy --workspace --all-targets -- -D warnings
	cargo machete
	cargo doc --workspace --no-deps
	typos

# The in-memory types, the storage types and the crates that write them to
# disk must not depend on a protobuf crate, so that no protobuf type gets
# embedded in them again.
PROTO_FREE_CRATES = databend-meta-types databend-meta-storage-types \
	databend-meta-raft-log databend-meta-snapshot-db databend-meta-leveled-store \
	databend-meta-sled-store
# These receive the V003 snapshot of `RaftService`, so they depend on
# `databend-meta-raft-types`, but not on the protobufs of `MetaService`.
GRPC_PROTO_FREE_CRATES = databend-meta-state-machine databend-meta-snapshot-store \
	databend-meta-store-compat

proto-deps-lint:
	@set -e; \
	check() { \
		pattern=$$1; shift; \
		for p in "$$@"; do \
			tree=$$(cargo tree -e normal -p $$p --prefix none); \
			found=$$(printf '%s\n' "$$tree" | grep -E "^($$pattern) " | sort -u); \
			if [ -n "$$found" ]; then echo "$$p depends on a protobuf crate:"; echo "$$found"; exit 1; fi; \
		done; \
	}; \
	check 'databend-meta-proto|databend-meta-raft-types' $(PROTO_FREE_CRATES); \
	check 'databend-meta-proto' $(GRPC_PROTO_FREE_CRATES)

# Outside their tests, the crates under `crates/client` depend on no crate under
# `crates/server`, and those under `crates/server` on none under
# `crates/client`: the two sides share only the crates under `crates/common`.
# Every feature and every target counts, so an optional dependency cannot hide
# an edge.
crate_names = $(foreach f,$(wildcard crates/$(1)/*/Cargo.toml),$(shell awk -F'"' '/^name *=/ {print $$2; exit}' $(f)))
CLIENT_CRATES = $(call crate_names,client)
SERVER_CRATES = $(call crate_names,server)

client-server-deps-lint:
	@set -e; \
	check() { \
		side=$$1; pattern=$$(echo $$2 | tr ' ' '|'); shift 2; \
		for p in "$$@"; do \
			tree=$$(cargo tree -e normal --all-features --target all -p $$p --prefix none); \
			found=$$(printf '%s\n' "$$tree" | grep -E "^($$pattern) " | sort -u); \
			if [ -n "$$found" ]; then echo "$$p depends on a $$side crate:"; echo "$$found"; exit 1; fi; \
		done; \
	}; \
	check server '$(SERVER_CRATES)' $(CLIENT_CRATES); \
	check client '$(CLIENT_CRATES)' $(SERVER_CRATES)

# Type checking
check:
	cargo check --workspace --all-targets

# Build
build: compat-history
	cargo build --workspace

build-release:
	cargo build --workspace --release

# Testing
test: compat-history unit-test

unit-test:
	ulimit -n 10000 2>/dev/null || true; \
	ulimit -s 16384 2>/dev/null || true; \
	RUST_LOG="ERROR" cargo nextest run --workspace

# Coverage report (requires cargo-llvm-cov: `make setup`)
coverage:
	cargo llvm-cov nextest --workspace

coverage-html:
	cargo llvm-cov nextest --workspace --html
	@echo "Report: target/llvm-cov/html/index.html"

miri:
	cargo miri setup
	MIRIFLAGS="-Zmiri-disable-isolation" cargo miri test --no-default-features

# Update compatibility history
compat-history:
	python3 docs/update-compat-history.py

# Raft protocol backward compatibility test
#
# Builds bin-current/ (the working source tree) plus every bin-v*/ workspace
# (each pinned to a released tag). New old versions added under
# crates/tests/raft-protocol-compat/bin-v<TAG>/ are picked up automatically.
raft-protocol-compat-lint:
	cd crates/tests/raft-protocol-compat && python3 -m unittest test_checks
	@set -e; for d in crates/tests/raft-protocol-compat/bin-current crates/tests/raft-protocol-compat/bin-v*; do \
		[ -d "$$d" ] || continue; \
		echo "==> Linting $$d"; \
		cargo fmt --manifest-path $$d/Cargo.toml -- --check; \
		cargo clippy --manifest-path $$d/Cargo.toml --all-targets -- -D warnings; \
	done

raft-protocol-compat-build:
	@set -e; for d in crates/tests/raft-protocol-compat/bin-current crates/tests/raft-protocol-compat/bin-v*; do \
		[ -d "$$d" ] || continue; \
		echo "==> Building $$d"; \
		cargo build --manifest-path $$d/Cargo.toml; \
	done

test-raft-protocol-compat: raft-protocol-compat-build
	python3 crates/tests/raft-protocol-compat/test_meta_meta.py --skip-build

# Cleanup
clean:
	cargo clean
	rm -rf ./_meta*/ ./_logs*/

# Documentation
doc:
	cargo doc --workspace --no-deps

doc-open:
	cargo doc --workspace --no-deps --open
