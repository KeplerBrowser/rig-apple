# Contributing

Issues and pull requests are welcome. Include the macOS, Xcode and Rust versions
when reporting a build or inference problem. Keep examples free of personal data.

## Checks

```sh
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

The default tests use the in-process Swift bridge, native tool callbacks and Rig's
agent runner, with scripted generation. They do not need an available system
model. They check callback IDs, execution counts, cancellation, schema conversion
and isolation between overlapping conversations.

On a Mac with Apple Intelligence available, run the live tests as well:

```sh
cargo test --locked --lib live_ -- --ignored --test-threads=1
```

These tests use the system model to check tool execution, cancellation during a
Rust tool call, simultaneous conversations, streamed history and guided output. They require access to Apple's
local inference service. Hosted CI runs the deterministic tests only.

Run `cargo fmt` before committing Rust changes. Keep the native protocol private
to the crate. Unsupported request options or schema constraints should
return an error; add a regression test when extending that boundary.
