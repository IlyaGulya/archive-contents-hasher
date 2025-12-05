# Repository Guidelines

## Project Structure & Module Organization
- Workspace root `Cargo.toml` wires the `core` and `cli` crates; run workspace-aware commands from here.
- `core/src` houses the hashing engine (archive scanners, worker orchestration, budgeting helpers) with unit tests alongside modules.
- `cli/src` contains argument parsing, progress UI, and CSV output wiring; integrate new user-facing options here.
- Integration tests live in `cli/tests/integration.rs`; add scenario-driven cases here to exercise the binary end-to-end.
- Build artifacts land in `target/`; avoid committing anything from this directory.

## Build, Test, and Development Commands
- `cargo check --workspace` quickly validates that all crates compile.
- `cargo test --workspace` runs library and CLI tests; use `-- --nocapture` when diagnosing failures.
- `cargo run --release -p cli -- <input.tar> <output.csv>` executes the packaged binary with realistic performance.
- `cargo build --release` produces `target/release/archive-contents-hasher` for distribution.
- `cargo fmt --all` and `cargo clippy --workspace --all-targets -- -D warnings` enforce formatting and lint cleanliness before submitting changes.

## Coding Style & Naming Conventions
- Follow `rustfmt` defaults (4-space indentation, trailing commas, 100-column width); never hand-format around them.
- Prefer `snake_case` for modules and functions, `CamelCase` for types, and `SCREAMING_SNAKE_CASE` for constants.
- Use `anyhow::Context` to wrap user-visible errors; propagate internal errors with `?` for clarity.
- Keep CLI-facing structs in `cli/src/args.rs` serializable via `clap::Parser` patterns and document new flags inline.

## Testing Guidelines
- Co-locate unit tests with the modules they exercise using `#[cfg(test)]` blocks; mirror module names for clarity.
- Name integration tests descriptively (e.g., `hashes_small_files`) and place shared fixtures under `cli/tests/fixtures/` if needed.
- Target meaningful coverage of compressed and uncompressed paths; use temporary directories via `tempfile` for isolation.
- Run `cargo test --package cli --test integration` before opening a PR to ensure CLI regressions are caught.

## Commit & Pull Request Guidelines
- Commit messages should be short, imperative summaries (e.g., `Add adaptive queue tuning`), with optional detail in the body.
- Group unrelated changes into separate commits to keep review history focused.
- Pull requests need: a concise description of intent, reproduction steps or benchmarks when perf changes, and links to related issues.
- Include `ACH_DEBUG=1 cargo run ...` output or screenshots when UX changes affect progress bars or logs.
- Confirm formatting, clippy, and the full test suite pass locally; note anything skipped in the PR description.
