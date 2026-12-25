"""Check that every groovemap-music/automation pin is a release: ``@<40 lowercase hex> # vX.Y.Z``.

Offline by default: parse .github/workflows/*.yml and *.yaml, failing closed. With ``--verify`` it also
asks the automation repository's own tag refs (``git ls-remote``) whether each pinned SHA is the commit
its ``# vX.Y.Z`` tag peels to. The SHA itself is never resolved, because that also resolves fork commits.

Runs on the standard library alone and on any python3 from 3.9 up, so CI uses the runner's own interpreter.
``--print-sha NAME`` prints the one SHA that workflow NAME (for example reusable-ci.yml) is pinned to.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path


AUTOMATION_URL = "https://github.com/groovemap-music/automation.git"
REPOSITORY_NAME = "groovemap-music/automation"

# The only accepted shape of a line that names the automation repository. [ \t], never \s.
PIN_LINE = re.compile(
    r"^[ \t]*(?:-[ \t]+)?uses:[ \t]+groovemap-music/automation/\.github/workflows/"
    r"([A-Za-z0-9][A-Za-z0-9._-]*\.yml)@([0-9a-f]{40}) # (v[0-9]+\.[0-9]+\.[0-9]+)$"
)
# Where a `uses:` key may sit: the start of a line, after an optional block-sequence dash.
PLAIN_USES_KEY = re.compile(r"^[ \t]*(?:-[ \t]+)?uses:(?:[ \t]|$)")
# Any other spelling of the key (quoted, in a flow mapping, after `?`) could hide a reference.
ANY_USES_KEY = re.compile(r"""(?:^|[^A-Za-z0-9_-])["']?uses["']?[ \t]*:""", re.IGNORECASE)
COMPLEX_KEY = re.compile(r"^[ \t]*\?(?:[ \t]|$)")
# Characters a value may not start with: quoted, anchored, aliased, tagged, flow or block-scalar forms.
UNPLAIN_VALUE_START = frozenset("\"'&*!|>[]{}%@`")
# Characters YAML 1.1 parsers treat as line breaks (besides LF and CR), plus control characters.
HIDING_CHARACTERS = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\x85\u2028\u2029\ufeff]")
BARE_CR = re.compile(r"\r(?!\n)")
TAG_REF = re.compile(r"^(?P<sha>[0-9a-f]{40})\t(?P<ref>[^\t]+)$")


class Pin:
    """One validated reference to a reusable automation workflow."""

    def __init__(self, path: str, line: int, workflow: str, sha: str, tag: str) -> None:
        self.path = path
        self.line = line
        self.workflow = workflow
        self.sha = sha
        self.tag = tag


def scan_text(path: str, text: str) -> tuple[list[Pin], list[str]]:
    """Return the pins in one workflow file and every reason the file cannot be trusted."""
    errors: list[str] = []
    if "\\" in text:
        errors.append(f"{path}: a backslash can hide a reference from line matching; remove it")
    if BARE_CR.search(text):
        errors.append(f"{path}: a bare carriage return can hide a reference from line matching")
    if HIDING_CHARACTERS.search(text):
        errors.append(f"{path}: control characters, BOMs and Unicode line separators are not allowed")
    pins: list[Pin] = []
    for number, line in enumerate(text.replace("\r\n", "\n").split("\n"), start=1):
        where = f"{path}:{number}"
        named = REPOSITORY_NAME in line.lower()
        match = PIN_LINE.match(line)
        if match:
            pins.append(Pin(path, number, match.group(1), match.group(2), match.group(3)))
            continue
        if named:
            errors.append(
                f"{where}: a line naming {REPOSITORY_NAME} must be exactly 'uses: {REPOSITORY_NAME}/.github/workflows/<file>.yml@<40 lowercase hex> # vX.Y.Z'"
            )
            continue
        if COMPLEX_KEY.match(line):
            errors.append(f"{where}: explicit '?' keys are not allowed in workflows")
        elif ANY_USES_KEY.search(line):
            plain = PLAIN_USES_KEY.match(line)
            value = line[plain.end() :].lstrip(" \t") if plain else ""
            if not plain or (value and value[0] in UNPLAIN_VALUE_START):
                errors.append(f"{where}: quoted, flow or anchored 'uses:' syntax is not allowed")
    return pins, errors


def scan_workflows(root: Path) -> tuple[list[Pin], list[str]]:
    """Scan every workflow file under ``root`` and require at least one pin."""
    directory = root / ".github" / "workflows"
    pins: list[Pin] = []
    errors: list[str] = []
    files = sorted([*directory.glob("*.yml"), *directory.glob("*.yaml")])
    for file in files:
        try:
            text = file.read_bytes().decode("utf-8")
        except (OSError, UnicodeDecodeError) as error:
            errors.append(f"{file.name}: unreadable as UTF-8 ({error.__class__.__name__})")
            continue
        found, problems = scan_text(f".github/workflows/{file.name}", text)
        pins.extend(found)
        errors.extend(problems)
    if not pins and not errors:
        errors.append(f"no {REPOSITORY_NAME} pin found under .github/workflows")
    return pins, errors


def peeled_commit(output: str, tag: str) -> str | None:
    """Return the commit ``tag`` peels to, from ``git ls-remote`` output, or None when the tag is missing.

    Annotated tags list the tag object on the tag's own line and the commit on the ``^{}`` line.
    A lightweight tag lists the commit directly. Other refs the pattern happened to match are ignored.
    """
    direct = f"refs/tags/{tag}"
    seen: dict[str, str] = {}
    for line in output.splitlines():
        if not line.strip():
            continue
        match = TAG_REF.match(line)
        if not match:
            msg = f"unexpected git ls-remote line: {line[:80]!r}"
            raise ValueError(msg)
        if match.group("ref") in (direct, f"{direct}^{{}}"):
            if match.group("ref") in seen:
                msg = f"duplicate git ls-remote line for {match.group('ref')}"
                raise ValueError(msg)
            seen[match.group("ref")] = match.group("sha")
    if f"{direct}^{{}}" in seen:
        if direct not in seen:
            msg = f"peeled line without a tag line for {tag}"
            raise ValueError(msg)
        return seen[f"{direct}^{{}}"]
    return seen.get(direct)


def verify_pin(pin: Pin, output: str) -> str | None:
    """Return an error when ``output`` does not show the pinned SHA as the commit its tag peels to."""
    where = f"{pin.path}:{pin.line}"
    try:
        commit = peeled_commit(output, pin.tag)
    except ValueError as error:
        return f"{where}: {error}"
    if commit is None:
        return f"{where}: {REPOSITORY_NAME} has no tag {pin.tag}"
    if commit != pin.sha:
        return f"{where}: {pin.tag} peels to {commit}, but the pin is {pin.sha}"
    return None


def remote_tag_refs(tag: str, url: str = AUTOMATION_URL) -> str:
    """Ask the automation repository's own refs for ``tag`` and its peeled commit."""
    result = subprocess.run(  # noqa: S603
        ["git", "ls-remote", url, f"refs/tags/{tag}", f"refs/tags/{tag}^{{}}"],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    if result.returncode != 0:
        msg = f"git ls-remote {url} failed with exit {result.returncode}"
        raise RuntimeError(msg)
    return result.stdout


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="repository root (default: the current directory)")
    parser.add_argument("--verify", action="store_true", help="also check each pinned SHA against its tag on the automation repository (network)")
    parser.add_argument("--print-sha", metavar="NAME", help="print the single SHA workflow NAME is pinned to, for example reusable-ci.yml")
    args = parser.parse_args(argv)

    pins, errors = scan_workflows(args.root)
    sha = ""
    if args.print_sha:
        shas = sorted({pin.sha for pin in pins if pin.workflow == args.print_sha})
        if len(shas) != 1:
            errors.append(f"{args.print_sha} must be pinned to exactly one commit, found {len(shas)}")
        else:
            sha = shas[0]
    if args.verify and not errors:
        for sha_tag in sorted({(pin.sha, pin.tag) for pin in pins}):
            group = [pin for pin in pins if (pin.sha, pin.tag) == sha_tag]
            try:
                output = remote_tag_refs(sha_tag[1])
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                errors.append(f"{group[0].path}:{group[0].line}: cannot verify {sha_tag[1]}: {error}")
                continue
            problem = verify_pin(group[0], output)
            if problem:
                errors.append(problem)
    for error in errors:
        print(f"ERROR {error}", file=sys.stderr)
    if errors:
        return 1
    if args.print_sha:
        print(sha)
    else:
        print(
            f"OK {len(pins)} {REPOSITORY_NAME} pin(s) are '@<sha> # vX.Y.Z'" + (", and each is its tag's commit" if args.verify else ""),
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
