"""Fail when the public docs or source comments use private names a reader cannot follow."""

import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

# Each rule names a private thing: a host, a tracker id, a private repository.
RULES = (
    ("host name 'lux'", re.compile(r"\blux\b", re.IGNORECASE)),
    ("tracker id", re.compile(r"\bgm-[a-z]+(?:-[a-z]+)*-[a-z0-9]{2,5}\b")),
    ("private repository 'planning-archive'", re.compile(r"planning-archive")),
)

# The package's own source is public too, so its comments and docstrings are checked with the docs.
PACKAGE = "brainztableinator"


def public_docs(root: Path) -> list[Path]:
    """Return the README, the changelog, every Markdown file under docs/, and the package source."""
    package = root / PACKAGE
    return [
        root / "README.md",
        root / "CHANGELOG.md",
        *sorted((root / "docs").rglob("*.md")),
        *sorted(path for path in package.rglob("*") if path.suffix in {".md", ".py"}),
    ]


def violations(root: Path) -> list[str]:
    """Return one 'path:line: reason' per private name in the public docs."""
    found: list[str] = []
    for path in public_docs(root):
        if not path.is_file():
            continue
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            for reason, pattern in RULES:
                if pattern.search(line):
                    found.append(f"{path.relative_to(root)}:{number}: {reason}")
    return found


def main() -> int:
    """Print every violation and return a failing status when there is one."""
    found = violations(ROOT)
    for item in found:
        print(item, file=sys.stderr)
    if found:
        print(f"ERROR {len(found)} private name(s) in public docs", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
