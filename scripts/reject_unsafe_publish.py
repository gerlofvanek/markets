"""Fail a publish when order-book files contain HTML or script text.

GitHub Pages hosts these files, and a string such as an img onerror handler
in orderbook.json is enough for the repo to be disabled. The scrape calls
this before git add.
"""
from __future__ import annotations

import sys
from pathlib import Path

# "<" catches tags. The other two catch a handler that was split around the bracket.
_TEXT_NEEDLES = ("onerror", "javascript:")


def unsafe_marker(text: str) -> str | None:
    if "<" in text:
        return "<"
    lowered = text.lower()
    for needle in _TEXT_NEEDLES:
        if needle in lowered:
            return needle
    return None


def scan_paths(paths: list[Path]) -> list[str]:
    hits: list[str] = []
    for path in paths:
        if path.is_dir():
            files = sorted(p for p in path.rglob("*") if p.is_file())
        elif path.is_file():
            files = [path]
        else:
            continue
        for file in files:
            try:
                text = file.read_text(encoding="utf-8", errors="replace")
            except OSError as exc:
                hits.append(f"{file}: {exc}")
                continue
            marker = unsafe_marker(text)
            if marker:
                hits.append(f"{file}: contains {marker!r}")
    return hits


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    paths = [Path(a) for a in args] or [
        Path("orderbook.json"), Path("health.json"), Path("snapshots"),
    ]
    hits = scan_paths(paths)
    if not hits:
        return 0
    print("refusing to publish:", file=sys.stderr)
    for hit in hits:
        print(hit, file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
