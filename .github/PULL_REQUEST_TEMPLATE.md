## Summary

Explain what this PR changes and why. Link the related issue with `Closes #<number>` if applicable.

## Affected components

- [ ] Rust core (`crates/mcp-reaper-core`)
- [ ] Watchdog (`crates/mcp-reaper-watchdog`)
- [ ] Node.js binding (`bindings/node`)
- [ ] Python binding (`bindings/python`)
- [ ] Examples, docs, or CI

## Tested operating systems

- [ ] Linux
- [ ] macOS
- [ ] Windows

## Verification

Check only the commands you actually ran locally and include key output when helpful.

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --workspace --all-targets -- -D warnings`
- [ ] `cargo test -p mcp-reaper-core`
- [ ] Node.js (`tsc --noEmit`, `node test/smoke.mjs`, `node test/e2e_official_sdk.mjs`)
- [ ] Python (`python tests/test_smoke.py`, `pytest tests/test_e2e_official_sdk.py`)
- [ ] Example change executed end-to-end against real dependencies
