"""The automation pin verifier, on recorded ``git ls-remote`` output and synthetic workflows; no network."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from scripts import check_automation_pin as pin_check


ROOT = Path(__file__).parent.parent
SHA = "8e00573c94eac5e4f9a5cad6b989b51f6572fde5"
TAG_OBJECT = "1127a8f8a7e9a9202bbe69aed94aa52ffb01795a"
OTHER = "233a6a1d2c29f8c8fe6a7c36b19dc385936a044c"
ANNOTATED = f"{TAG_OBJECT}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.0^{{}}\n"
LIGHTWEIGHT = f"{SHA}\trefs/tags/v0.1.0\n"
USES = "groovemap-music/automation/.github/workflows/reusable-ci.yml"
GOOD = f"    uses: {USES}@{SHA} # v0.1.0"


def scan(*lines: str) -> tuple[list[pin_check.Pin], list[str]]:
    return pin_check.scan_text("w.yml", "jobs:\n  a:\n" + "\n".join(lines) + "\n")


def one_pin() -> pin_check.Pin:
    pins, errors = scan(GOOD)
    assert not errors
    return pins[0]


def test_good_pin_is_parsed() -> None:
    pins, errors = scan(GOOD, f"      - uses: {USES}@{SHA} # v1.22.333")
    assert errors == []
    assert [(p.workflow, p.sha, p.tag) for p in pins] == [("reusable-ci.yml", SHA, "v0.1.0"), ("reusable-ci.yml", SHA, "v1.22.333")]


def test_repository_workflows_are_pinned_to_a_release() -> None:
    pins, errors = pin_check.scan_workflows(ROOT)
    assert errors == []
    assert {p.workflow for p in pins} == {"reusable-ci.yml", "reusable-release.yml"}
    assert all(re.fullmatch(r"[0-9a-f]{40}", p.sha) and re.fullmatch(r"v\d+\.\d+\.\d+", p.tag) for p in pins)


@pytest.mark.parametrize(
    "line",
    [
        f"    uses: {USES}@{SHA}",
        f"    uses: {USES}@{SHA}  # v0.1.0",
        f"    uses: {USES}@{SHA} #v0.1.0",
        f"    uses: {USES}@{SHA} # v0.1",
        f"    uses: {USES}@{SHA} # v0.1.0-rc1",
        f"    uses: {USES}@{SHA} # v0.1.0 ",
        f"    uses: {USES}@{SHA.upper()} # v0.1.0",
        f"    uses: {USES}@{SHA[:39]} # v0.1.0",
        f"    uses: {USES}@main # v0.1.0",
        f"    uses: {USES}@v0.1.0",
        f"    uses: {USES}",
        f"    uses: GrooveMap-Music/Automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0",
        f"    uses: groovemap-music/automation/.github/workflows/sub/reusable-ci.yml@{SHA} # v0.1.0",
        f"    uses:\u00a0{USES}@{SHA} # v0.1.0",
        f"    uses: {USES}@{SHA} # v0.1.0 # v0.2.0",
        f"    - run: echo {USES}@{SHA} # v0.1.0",
        f"    # {USES}@{SHA} # v0.1.0",
    ],
)
def test_misshapen_references_fail(line: str) -> None:
    pins, errors = scan(line)
    assert errors, line
    assert pins == []


@pytest.mark.parametrize(
    "line",
    [
        f'    "uses": {USES}@{SHA} # v0.1.0',
        f"    uses: '{USES}@{SHA}' # v0.1.0",
        f'    uses: "{USES}@{SHA}" # v0.1.0',
        f"    {{uses: {USES}@{SHA}}} # v0.1.0",
        f"    - {{ uses: {USES}@{SHA} }}",
        f"    uses: &p {USES}@{SHA} # v0.1.0",
        f"    uses: !!str {USES}@{SHA} # v0.1.0",
        "    uses: *p",
        "    uses: &p x",
        '    uses: "x"',
        "    uses: |",
        "    uses: >-",
        "    ? uses",
        "    ? uses: x",
        '    {"uses": x}',
        "    a: {uses: x}",
        f"    uses:\n      {USES}@{SHA} # v0.1.0",
        f"    USES: {USES}@{SHA} # v0.1.0",
    ],
)
def test_quoted_flow_and_anchored_uses_fail(line: str) -> None:
    _, errors = scan(line)
    assert errors, line


@pytest.mark.parametrize(
    "text",
    [
        f"x: 1\\\n{GOOD}\n",
        f'    uses: "groovemap-music/auto\\\n  mation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0"\n',
        "    run: |\n      echo a \\\n      b\n",
        f"{GOOD}\rfoo\n",
        "a: b\rc: d\n",
        f"{GOOD}\x85\n",
        f"{GOOD}\u2028\n",
        f"{GOOD}\x00\n",
        f"\ufeff{GOOD}\n",
    ],
)
def test_escapes_and_hidden_line_breaks_fail(text: str) -> None:
    _, errors = pin_check.scan_text("w.yml", text)
    assert errors, repr(text)


def test_crlf_lines_are_not_a_bare_cr() -> None:
    pins, errors = pin_check.scan_text("w.yml", f"jobs:\r\n  a:\r\n{GOOD}\r\n")
    assert errors == []
    assert len(pins) == 1


def test_plain_uses_for_other_repositories_is_fine() -> None:
    _, errors = scan("    uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1", "      - uses: actions/cache@abc")
    assert errors == []


def test_verify_accepts_annotated_and_lightweight_tags() -> None:
    assert pin_check.verify_pin(one_pin(), ANNOTATED) is None
    assert pin_check.verify_pin(one_pin(), LIGHTWEIGHT) is None


def test_verify_rejects_a_sha_that_is_not_the_tags_commit() -> None:
    for output in (ANNOTATED.replace(SHA, OTHER), LIGHTWEIGHT.replace(SHA, OTHER)):
        error = pin_check.verify_pin(one_pin(), output)
        assert error and "peels to" in error


def test_verify_never_accepts_the_tag_object_as_the_commit() -> None:
    pin = pin_check.Pin("w.yml", 1, "reusable-ci.yml", TAG_OBJECT, "v0.1.0")
    error = pin_check.verify_pin(pin, ANNOTATED)
    assert error and SHA in error


@pytest.mark.parametrize("output", ["", "\n"])
def test_verify_fails_on_a_missing_tag(output: str) -> None:
    error = pin_check.verify_pin(one_pin(), output)
    assert error and "no tag v0.1.0" in error


def test_verify_ignores_other_refs_the_pattern_matched() -> None:
    other = f"{OTHER}\trefs/tags/fork/refs/tags/v0.1.0\n{OTHER}\trefs/tags/fork/refs/tags/v0.1.0^{{}}\n"
    assert pin_check.verify_pin(one_pin(), other + ANNOTATED) is None
    assert pin_check.verify_pin(one_pin(), other) is not None


@pytest.mark.parametrize(
    "output",
    [
        "garbage\n",
        f"{SHA} refs/tags/v0.1.0\n",
        f"{SHA}\trefs/tags/v0.1.0\n{OTHER}\trefs/tags/v0.1.0\n",
        f"{SHA}\trefs/tags/v0.1.0^{{}}\n",
    ],
)
def test_verify_fails_closed_on_malformed_output(output: str) -> None:
    assert pin_check.verify_pin(one_pin(), output) is not None


def write_workflow(root: Path, name: str, text: str) -> None:
    directory = root / ".github" / "workflows"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / name).write_text(text)


def test_cli_prints_the_single_sha_and_rejects_two(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    write_workflow(tmp_path, "a.yml", f"jobs:\n  a:\n{GOOD}\n")
    assert pin_check.main(["--root", str(tmp_path), "--print-sha", "reusable-ci.yml"]) == 0
    assert capsys.readouterr().out.strip() == SHA
    write_workflow(tmp_path, "b.yml", f"jobs:\n  b:\n    uses: {USES}@{OTHER} # v0.0.9\n")
    assert pin_check.main(["--root", str(tmp_path), "--print-sha", "reusable-ci.yml"]) == 1
    assert pin_check.main(["--root", str(tmp_path)]) == 0


def test_cli_fails_without_any_pin_and_on_yaml_extension_files(tmp_path: Path) -> None:
    write_workflow(tmp_path, "a.yml", "jobs: {}\n")
    assert pin_check.main(["--root", str(tmp_path)]) == 1
    write_workflow(tmp_path, "b.yaml", f"jobs:\n  a:\n    uses: {USES}@main\n")
    assert pin_check.main(["--root", str(tmp_path)]) == 1


def test_cli_verify_uses_recorded_output(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_workflow(tmp_path, "a.yml", f"jobs:\n  a:\n{GOOD}\n")
    monkeypatch.setattr(pin_check, "remote_tag_refs", lambda _tag: ANNOTATED)
    assert pin_check.main(["--root", str(tmp_path), "--verify"]) == 0
    monkeypatch.setattr(pin_check, "remote_tag_refs", lambda _tag: ANNOTATED.replace(SHA, OTHER))
    assert pin_check.main(["--root", str(tmp_path), "--verify"]) == 1

    def unreachable(_tag: str) -> str:
        msg = "offline"
        raise RuntimeError(msg)

    monkeypatch.setattr(pin_check, "remote_tag_refs", unreachable)
    assert pin_check.main(["--root", str(tmp_path), "--verify"]) == 1
