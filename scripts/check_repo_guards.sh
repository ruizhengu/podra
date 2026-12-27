#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

# 1. Headless isolation: podra-core and podra-cli must never pull GUI, Metal, or unrelated crates.
headless_tree="$(cargo tree -e normal --prefix none -p podra-core -p podra-cli)"
for forbidden in gpui gpui_platform metal anyhow image toml_edit; do
    if printf '%s\n' "$headless_tree" | grep -Eq "^${forbidden} v"; then
        echo "ERROR: headless crate depends on forbidden package '${forbidden}'" >&2
        exit 1
    fi
done

# 2. Core seam traits must exist as public traits.
for trait_name in FleetControl DeviceBackend FrameSource AgentRuntime; do
    if ! grep -Eq "^pub trait ${trait_name}\b" crates/*/src/*.rs crates/*/src/*/*.rs; then
        echo "ERROR: missing core seam trait 'pub trait ${trait_name}'" >&2
        exit 1
    fi
done

# 3. No PR number citations in Rust comments under crates/.
if grep -rnE '(//|/\*).*PR #[0-9]+' crates/; then
    echo "ERROR: found PR number citation in Rust comments under crates/" >&2
    exit 1
fi

# 4. Doc-drift check: verify markdown links and backticked repo paths in agent-facing docs exist.
python3 - <<'PY'
import pathlib, re, sys

root = pathlib.Path(".")
docs = [p for p in [root / "AGENTS.md", root / "CODING_STANDARDS.md", root / "docs" / "ARCHITECTURE.md"] if p.exists()]
errors = []

link_re = re.compile(r'\[[^\]]+\]\(([^)#]+)(?:#[^)]+)?\)')
path_re = re.compile(r'`((?:crates|docs|scripts|\.github|\.stitch)/[A-Za-z0-9_./-]+|(?:AGENTS|CODING_STANDARDS)\.md|Cargo\.toml)`')

for doc in docs:
    text = doc.read_text(encoding="utf-8")
    for m in link_re.finditer(text):
        target = m.group(1)
        if target.startswith(("http://", "https://", "mailto:")):
            continue
        resolved = (doc.parent / target).resolve()
        if not resolved.exists():
            errors.append(f"{doc}: broken link target '{target}'")
    for m in path_re.finditer(text):
        rel = m.group(1).rstrip("/")
        if not (root / rel).exists():
            errors.append(f"{doc}: missing referenced path '{rel}'")

if errors:
    for err in errors:
        print(f"ERROR: {err}", file=sys.stderr)
    sys.exit(1)
PY

echo "All repo guards passed."
