"""An sdist built on a developer machine must not carry local tracker or tool state."""

import shutil
import subprocess
import tarfile
from pathlib import Path


ROOT = Path(__file__).parent.parent
LOCAL_STATE = (".beads", ".bh", ".repowise", ".100x")
ALLOWED_TOP_LEVEL = {
    "brainztableinator",
    "contracts",
    "tests",
    "docs",
    "scripts",
    "README.md",
    "LICENSE",
    "CHANGELOG.md",
    "pyproject.toml",
    "uv.lock",
    "Justfile",
    "Dockerfile",
    "PKG-INFO",
    ".gitignore",  # hatchling always ships it
}


def test_sdist_excludes_directories_hidden_from_git_by_info_exclude(tmp_path: Path) -> None:
    source = tmp_path / "source"
    shutil.copytree(
        ROOT,
        source,
        ignore=shutil.ignore_patterns(".git", ".venv", "dist", "__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache", ".coverage*"),
    )
    # .gitignore does not name these, exactly like a checkout that hides them via .git/info/exclude.
    for name in LOCAL_STATE:
        (source / name).mkdir(exist_ok=True)
        (source / name / "private.txt").write_text("private tracker state\n")

    uv = shutil.which("uv")
    assert uv is not None
    out = tmp_path / "out"
    subprocess.run(  # noqa: S603 - fixed uv invocation on a temporary copy
        [uv, "build", "--sdist", "--out-dir", str(out), str(source)],
        check=True,
        capture_output=True,
        text=True,
        timeout=300,
    )

    (sdist,) = out.glob("*.tar.gz")
    with tarfile.open(sdist) as archive:
        top_level = {Path(name).parts[1] for name in archive.getnames() if len(Path(name).parts) > 1}
    assert top_level <= ALLOWED_TOP_LEVEL, sorted(top_level - ALLOWED_TOP_LEVEL)
    assert not top_level & set(LOCAL_STATE)
