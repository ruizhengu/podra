#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

# 1. Headless isolation: podra-core and podra-cli must never pull GUI, Metal, or unrelated crates.
headless_tree="$(cargo tree -e normal --prefix none -p podra-core -p podra-cli)"
for forbidden in gpui gpui_platform metal anyhow image toml_edit; do
    if grep -Eq "^${forbidden} v" <<<"$headless_tree"; then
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

# 3. No PR number citations in Rust comments under crates/ (Rust-comment-aware scan).
python3 - <<'PY'
import pathlib, re, sys

pr_re = re.compile(r"PR #[0-9]+")

def scan_rust_comments(path: pathlib.Path) -> list[tuple[int, str]]:
    text = path.read_text(encoding="utf-8")
    n = len(text)
    i = 0
    line = 1
    hits: list[tuple[int, str]] = []

    while i < n:
        ch = text[i]
        if ch == "\n":
            line += 1
            i += 1
            continue

        # Raw string literals: r"...", r#"..."#, br#"..."#, cr#"..."#
        if ch in ("r", "b", "c"):
            j = i
            if ch in ("b", "c") and j + 1 < n and text[j + 1] == "r":
                j += 1
            if text[j] == "r":
                k = j + 1
                while k < n and text[k] == "#":
                    k += 1
                if k < n and text[k] == '"':
                    hashes = k - (j + 1)
                    end_delim = '"' + ("#" * hashes)
                    end = text.find(end_delim, k + 1)
                    if end == -1:
                        break
                    line += text.count("\n", i, end + len(end_delim))
                    i = end + len(end_delim)
                    continue

        # Normal / byte / C string literals
        if ch == '"' or (ch in ("b", "c") and i + 1 < n and text[i + 1] == '"'):
            i += 1 if ch == '"' else 2
            while i < n:
                if text[i] == "\\":
                    if i + 1 < n and text[i + 1] == "\n":
                        line += 1
                    i += 2
                elif text[i] == '"':
                    i += 1
                    break
                else:
                    if text[i] == "\n":
                        line += 1
                    i += 1
            continue

        # Char / byte literals (avoid eating Rust lifetimes like 'a or 'static)
        if ch == "'" or (ch == "b" and i + 1 < n and text[i + 1] == "'"):
            start = i + (1 if ch == "'" else 2)
            if start < n and text[start] == "\\":
                end = text.find("'", start + 2)
                if end != -1 and "\n" not in text[start:end]:
                    i = end + 1
                    continue
            elif start + 1 < n and text[start + 1] == "'" and text[start] != "\n":
                i = start + 2
                continue

        # Line comment
        if ch == "/" and i + 1 < n and text[i + 1] == "/":
            end = text.find("\n", i + 2)
            if end == -1:
                end = n
            span = text[i:end]
            if pr_re.search(span):
                hits.append((line, span.strip()))
            i = end
            continue

        # Nested block comment
        if ch == "/" and i + 1 < n and text[i + 1] == "*":
            depth = 1
            start_i = i
            start_line = line
            i += 2
            while i < n and depth > 0:
                if text[i] == "\n":
                    line += 1
                    i += 1
                elif text[i] == "/" and i + 1 < n and text[i + 1] == "*":
                    depth += 1
                    i += 2
                elif text[i] == "*" and i + 1 < n and text[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            span = text[start_i:i]
            m = pr_re.search(span)
            if m:
                match_line = start_line + span.count("\n", 0, m.start())
                hits.append((match_line, m.group(0)))
            continue

        i += 1

    return hits

errors = []
for rs_file in sorted(pathlib.Path("crates").rglob("*.rs")):
    for lineno, snippet in scan_rust_comments(rs_file):
        errors.append(f"{rs_file}:{lineno}: {snippet}")

if errors:
    print("ERROR: found PR number citation in Rust comments under crates/:", file=sys.stderr)
    for err in errors:
        print(f"  {err}", file=sys.stderr)
    sys.exit(1)
PY

# 4. Doc-drift check: verify markdown links and backticked repo paths in AGENTS.md exist.
python3 - <<'PY'
import pathlib, re, sys

root = pathlib.Path(".")
docs = [p for p in [root / "AGENTS.md"] if p.exists()]
errors = []

link_re = re.compile(r'\[[^\]]+\]\(([^)#]+)(?:#[^)]+)?\)')
path_re = re.compile(r'`((?:crates|scripts|\.github)/[A-Za-z0-9_./-]+|AGENTS\.md|Cargo\.toml)`')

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
