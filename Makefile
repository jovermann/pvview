.PHONY: tsdb_server test lint

# rustup installs Cargo here even when the calling shell hasn't loaded its PATH.
CARGO ?= $(or $(shell command -v cargo),$(wildcard $(HOME)/.cargo/bin/cargo),cargo)

tsdb_server:
	$(CARGO) build --release --locked --target-dir target --bin tsdb_server
	@set -e; temp=$$(mktemp ./.tsdb_server.XXXXXX); \
	trap 'rm -f -- "$$temp"' EXIT; \
	install -m 755 target/release/tsdb_server "$$temp"; \
	mv -f -- "$$temp" ./tsdb_server

test:
	uv run --group dev pytest -q tests

PYLINT_OPTS = -d C0301,R0914,R0915,

lint:
	uv run --group dev pylint $(PYLINT_OPTS) tsdb.py
#	uv run --group dev pylint --disable=line-too-long *.py tests/*.py
