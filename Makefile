.PHONY: ci fix fmt clippy test audit deny build deb clean

# Run everything CI runs, in the same order.
# This is the thing to run before pushing.
ci: fmt clippy test audit deny

# Auto-fix formatting and clippy lint suggestions, then run the full CI suite.
fix:
	cargo clippy --fix --allow-dirty --allow-staged --all-targets
	cargo fmt
	$(MAKE) ci

fmt:
	cargo fmt --check

clippy:
	cargo clippy --locked --all-targets -- -D warnings

test:
	cargo test --locked

audit:
	cargo audit

deny:
	cargo deny --locked check

build:
	cargo build --locked --release

# Depends on build so the binary is always current.
deb: build
	cargo deb --no-build

clean:
	cargo clean
