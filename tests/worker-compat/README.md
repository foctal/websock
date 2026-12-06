# workers-rs compatibility test

This fixture compiles both facades with workers-rs 0.8.7 and its HTTP feature.
It checks dependency resolution for `wasm32-unknown-unknown`. It requires Rust
1.91 because of the SDK.

```sh
cargo check --manifest-path tests/worker-compat/Cargo.toml --locked --target wasm32-unknown-unknown
```
