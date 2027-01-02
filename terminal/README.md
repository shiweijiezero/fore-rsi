<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# `forersi-terminal`

`forersi-terminal` is the private Rust terminal multiplexer and workspace server bundled inside the `forersi` Python distribution. It drives ForeRSI's detached session server, live agent panes, sidebar status view, and the `Work progress` TUI pane.

## Build and packaging

The binary is compiled and installed automatically into wheel `libexec/forersi/` data by the root [setup.py](../setup.py) via `setuptools-rust`:

```bash
uv tool install --python 3.13 -e .
```

Direct Cargo checks (from this directory):

```bash
cargo fmt --check
cargo clippy --locked --all-targets
cargo test --locked
```

The pinned Rust toolchain is declared in [rust-toolchain.toml](./rust-toolchain.toml). The vendored `libghostty-vt` static library is built by [crates/ghostty-vt/build.rs](./crates/ghostty-vt/build.rs), which automatically bootstraps Zig and prefetches only the required `uucode`, `simdutf`, `highway`, `wuffs`, and `zlib` packages via [scripts/ensure_zig.py](./scripts/ensure_zig.py).

## Directory layout

- `src/`: Rust terminal client, detached server, pane lifecycle, IPC, and ForeRSI sidebar renderer.
- `crates/ghostty-vt/`: FFI crate and `build.rs` compiling vendored `libghostty-vt`.
- `vendor/`: Upstream vendored crates (`libghostty-vt`, `portable-pty`).
- `scripts/ensure_zig.py`: Verified Zig compiler and `libghostty-vt` dependency bootstrapper.
- `assets/`: Embedded dark/light logos and notification sound assets.

## Upstream attribution and license

Derived from Herdr and Ghostty's `libghostty-vt`, licensed under the [Apache License 2.0](../LICENSE).
