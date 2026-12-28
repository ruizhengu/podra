# AGENTS.md

Operational notes for agents working on Podra.

## Commands

```bash
# Full local CI gate (enforces fmt, clippy, tests, headless isolation, doc-path & comment guards)
cargo fmt --all -- --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace && ./scripts/check_repo_guards.sh

# Isolated local runs (never touch ~/.podra/daemon.sock)
cargo run -p podra-app -- --demo
cargo build -p podra-cli -p podra-app   # keeps sibling `podra` binary next to `podra-app`
cargo run -p podra-cli -- --socket /tmp/podra-dev.sock daemon
```

## Rules Automated Checks Cannot Catch

- **Throwaway state only**: use `tempfile::tempdir()` or `--socket <tmp>` for tests and experiments. Never mutate `~/.podra/` or real user MCP configs (`~/.claude.json`, `~/.cursor/mcp.json`, `~/.config/opencode/opencode.json`, `~/.gemini/settings.json`, `~/.codex/config.toml`).
- **Honest verification**: deterministic fakes (`FakeDeviceBackend`, `FakeFrameSource`, `FakeAgentRuntime`) do not prove real emulator boot, USB ADB, `scrcpy-server` streaming, VideoToolbox decoding, or GPUI rendering. Report what actually ran and what still requires hardware/macOS UI verification.
- **Minimal comments**: encode intent in clear names rather than prose comments. Keep docstrings to one line unless the interface is genuinely non-obvious. Never cite PR numbers or commit SHAs in code comments or test names.
