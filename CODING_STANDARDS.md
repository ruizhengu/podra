# Podra Coding Standards

This document is the normative engineering standard for all crates in the Podra workspace (`podra-core`, `podra-cli`, `podra-app`).

## 1. Rust Toolchain & Compiler Discipline

- **Edition & Resolver**: Rust **2024 edition** (`edition = "2024"`, `resolver = "2"`).
- **Zero-Warning Policy**: All crates must compile cleanly with zero warnings under:
  ```bash
  cargo fmt --all -- --check
  cargo clippy --workspace --all-targets -- -D warnings
  cargo test --workspace
  ```
- **Crate-Level Lints**: Every library and binary crate enables:
  ```rust
  #![deny(clippy::all)]
  #![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]
  ```
- **No `.unwrap()` or `.expect()` in Production Code**: Non-test code must never panic on recoverable or I/O conditions. Propagate errors with `?`, handle `Option`/`Result` explicitly, or recover locks via `.unwrap_or_else(PoisonError::into_inner)` when appropriate.
- **Typed Domain Errors**: Use `thiserror` (`PodraError` in `podra-core`) for all domain, backend, transport, and protocol errors. Avoid erasing error semantics into opaque strings inside `podra-core`; `anyhow` is reserved for top-level CLI/app entrypoints if needed.
- **Lock Safety**: Never hold a synchronous `std::sync::Mutex` across an `.await` point. Keep critical sections short, purely in-memory, and cancel-safe (using RAII guards for reservations that span `.await`).

## 2. Deep-Module Architecture & Seam Discipline

Podra follows the **deep-module vocabulary** strictly (see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)):

- **Module**: An interface paired with an implementation.
- **Interface**: Everything a caller must know to use a module correctly — types, invariants, ordering constraints, error modes, configuration, and performance characteristics.
- **Seam**: The location where an interface lives so behaviour can be swapped without editing callers.
- **Adapter**: A concrete implementation satisfying an interface at a seam.
- **Depth / Leverage / Locality**: Large behaviour behind a small interface, concentrating domain logic and verification in one place.

Rules:
1. **No Shallow Pass-Throughs (Deletion Test)**: Do not split cohesive control-plane invariants across thin `Manager`/`Service` wrappers. Keep port allocation, RAM-floor admission, lease state transitions, takeover parking, and TTL reaping inside the deep `Fleet` module behind `FleetControl`.
2. **Real Seams Only (Two-Adapters Rule)**: Introduce a public trait seam only when at least two concrete adapters exist (e.g., `FleetControl` has in-process `Fleet` and `DaemonClient`; `DeviceBackend` has real device adapters plus `FakeDeviceBackend`). Keep internal helpers private unless an integration boundary requires them.
3. **Thin Frontends**: `podra-cli`, `podra mcp`, and `podra-app` contain zero domain rules — they translate transport/UI input into `FleetControl` calls and render `FleetEvent`s.
4. **Headless Isolation**: `podra-core` and `podra-cli` must never depend on GPUI, Metal, or VideoToolbox.

## 3. Testing & TDD Discipline

- **Test at Public Seams**: Automated tests exercise public seam interfaces (`FleetControl`, `DaemonServer` ↔ `DaemonClient`) using deterministic adapters (`FakeDeviceBackend`, `FakeMemoryProbe`), never private internals or side-channel state inspection.
- **Red → Green Vertical Slices**: Build behaviour one vertical slice at a time — write a failing seam test, implement the minimal general solution to make it pass, then move to the next slice.
- **No Implementation-Coupled or Tautological Tests**: Tests must survive complete internal refactors as long as observable seam behaviour is unchanged, and expected values must come from domain specs rather than mirroring production formulas.
- **Dual-Mode Transport Parity**: Every core `FleetControl` behavioural test runs both (a) directly in-process against `Fleet<FakeDeviceBackend>` and (b) end-to-end across `DaemonServer` ↔ `DaemonClient` over a temporary Unix domain socket.

## 4. Formatting, Commits & PR Hygiene

- Run `cargo fmt --all` before committing.
- Keep PRs tightly scoped to a single architectural slice with clean, self-contained commits.
- Never commit `.podra/` runtime files, Unix sockets, or QCOW2 images.
