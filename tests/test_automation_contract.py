"""Static contracts for immutable, fail-closed repository automation."""

import re
from pathlib import Path


ROOT = Path(__file__).parent.parent
AUTOMATION_CI_REVISION = "233a6a1d2c29f8c8fe6a7c36b19dc385936a044c"
AUTOMATION_RELEASE_REVISION = "233a6a1d2c29f8c8fe6a7c36b19dc385936a044c"
PYTHON_LIBRARIES_REVISION = "c440b6f8c23850ab20eb2851d4603cb63a58ce91"


def test_reusable_workflows_are_immutably_pinned() -> None:
    expected = {
        "ci.yml": ("reusable-ci.yml", AUTOMATION_CI_REVISION),
        "release.yml": ("reusable-release.yml", AUTOMATION_RELEASE_REVISION),
    }
    for name, (reusable_name, revision) in expected.items():
        workflow = (ROOT / ".github" / "workflows" / name).read_text()
        refs = re.findall(
            rf"uses: groovemap-music/automation/\.github/workflows/{reusable_name}@([^\s]+)",
            workflow,
        )
        assert refs == [revision]
        assert "groovemap-music/.github/" not in workflow
        assert "secrets: inherit" not in workflow


def test_dependabot_pull_requests_run_the_ordinary_required_ci_graph() -> None:
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()

    assert "pull_request:" in workflow
    assert "schedule:" in workflow
    assert "workflow_dispatch:" in workflow
    jobs = workflow.split("jobs:\n", 1)[1]
    assert re.findall(r"^  ([a-zA-Z0-9_-]+):\s*$", jobs, re.MULTILINE) == ["required", "parity"]
    assert "jobs:\n  required:" in workflow
    assert "github.actor" not in workflow.lower()
    assert "dependabot" not in workflow.lower()
    assert "fallback-command" not in workflow
    assert "if:" not in workflow.lower()
    assert "continue-on-error" not in workflow

    for fragment in (
        "language: python",
        "setup-command: just setup",
        "check-command: just check",
        "coverage-command: just coverage",
        "audit-command: just audit",
        "license-command: just license-check",
        "secret-scan-command: just secret-scan",
        "package-command: just build",
        "install-command: just install-check",
        "image-command: just image",
        "integration-command: just test-integration",
        "coverage-files: coverage.xml",
        "upload-codecov: true",
        "CODECOV_TOKEN: ${{ secrets.CODECOV_TOKEN }}",
    ):
        assert fragment in workflow

    for marker in (
        "requires-private-library",
        "private-library-client-id",
        "private-library-revision",
        "private_library_private_key",
        "groovemap_ci_app_client_id",
        "groovemap_ci_app_private_key",
    ):
        assert marker not in workflow.lower()

    pyproject = (ROOT / "pyproject.toml").read_text()
    assert "https://github.com/groovemap-music/python-libraries.git" in pyproject
    assert PYTHON_LIBRARIES_REVISION in pyproject


def test_the_staged_runtime_wheel_is_built_from_the_locked_commit() -> None:
    """The runtime wheel carries no hash, so its source commit must be the one uv.lock records."""
    script = (ROOT / "scripts" / "prepare-runtime-wheel.sh").read_text()
    lock = (ROOT / "uv.lock").read_text()
    assert f'expected="{PYTHON_LIBRARIES_REVISION}"' in script
    assert set(re.findall(r"python-libraries\.git\?rev=([0-9a-f]{40})", lock)) == {PYTHON_LIBRARIES_REVISION}


def test_release_is_tag_only_attested_and_repository_named() -> None:
    workflow = (ROOT / ".github" / "workflows" / "release.yml").read_text()

    assert re.search(r'on:\s*\n  push:\s*\n    tags: \["v\*"\]', workflow)
    assert "workflow_dispatch:" not in workflow
    assert "schedule:" not in workflow
    assert "branches:" not in workflow
    assert "attestations: write" in workflow
    assert "id-token: write" in workflow
    assert "packages: write" in workflow
    assert "repository-name: musicbrainz-sql-loader" in workflow
    assert "release-command: just release-dry-run" in workflow
    assert "publish-image: true" in workflow
    assert re.findall(r"^\s+platforms:\s*(.+?)\s*$", workflow, re.MULTILINE) == ["linux/amd64,linux/arm64"]
    assert "arm64-runner:" not in workflow
    assert "prepare-image-command: just prepare-runtime-wheel" in workflow
    assert "latest" not in workflow.lower()
    for marker in (
        "requires-private-library",
        "private-library-client-id",
        "private-library-revision",
        "private_library_private_key",
        "groovemap_ci_app_client_id",
        "groovemap_ci_app_private_key",
    ):
        assert marker not in workflow.lower()


def test_required_regression_suites_remain_in_the_full_gate() -> None:
    expected_tests = {
        "tests/test_shutdown_delivery_churn.py": (
            "test_shutdown_guard_leaves_repeated_deliveries_unsettled",
            "test_shutdown_cancels_every_consumer_before_connection_close",
        ),
        "tests/test_brainztableinator.py": (
            "test_file_complete_message",
            "test_db_outage_waits_before_requeue",
            "test_pool_unavailable_is_transient",
        ),
        "tests/integration/test_delivery_postgres.py": (
            "test_successful_delivery_commits_before_ack",
            "test_constraint_failure_rolls_back_and_rejects",
            "test_connection_loss_requeues_after_the_outage_wait",
        ),
    }
    for relative_path, test_names in expected_tests.items():
        source = (ROOT / relative_path).read_text()
        for test_name in test_names:
            assert f"def {test_name}(" in source


def test_no_renovate_or_legacy_claude_workflow_exists() -> None:
    repository_paths = [path.relative_to(ROOT).as_posix().lower() for path in ROOT.rglob("*") if path.is_file()]
    assert not any("renovate" in path for path in repository_paths)
    assert not any(path.startswith(".github/workflows/claude") for path in repository_paths)


def test_the_lane_ci_runs_keeps_the_real_broker_proofs_alive() -> None:
    """Without the owned lane the real-broker tests skip, and nothing would say so."""
    recipe = (ROOT / "Justfile").read_text().split("test-integration:\n", 1)[1].split("\n\n", 1)[0]
    assert "scripts/test-admission-integration.sh" in recipe
    lane = (ROOT / "scripts/test-admission-integration.sh").read_text()
    assert "tests/integration/test_requeue_pacing_rabbitmq.py" in lane


def test_parity_runs_in_ci_as_its_own_job_with_nothing_skipped() -> None:
    """The parity lane rotted unseen while it was opt-in; CI now runs it on every PR and push to main."""
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    job = workflow.split("\n  parity:\n", 1)[1]
    assert "run: just test-parity" in job
    assert "continue-on-error" not in workflow
    assert re.search(r"on:\s*\n  pull_request:\s*\n  push:\s*\n    branches: \[main\]", workflow)
    # Every action is a full commit SHA, and the images and enricher revision stay pinned in the script.
    assert all(re.fullmatch(r"[0-9a-f]{40}", ref) for ref in re.findall(r"uses: actions/[\w-]+@(\S+)", job))
    script = (ROOT / "scripts" / "test-parity.sh").read_text()
    assert re.search(r"postgres:19-alpine@sha256:[0-9a-f]{64}", script)
    assert re.search(r"neo4j:2026-community@sha256:[0-9a-f]{64}", script)
    assert re.search(r"PARITY_ENRICHER_REVISION:-[0-9a-f]{40}\}", script)
    for skipper in ("--deselect", "xfail", "--reruns", "-k "):
        assert skipper not in script


def test_publication_hygiene_runs_the_fetched_pinned_recipe() -> None:
    """Setup fetches the script at the reusable-ci.yml pin; check runs it offline, with no vendored copy."""
    justfile = (ROOT / "Justfile").read_text()
    setup = justfile.split("\nsetup:\n", 1)[1].split("\n\n", 1)[0]
    source_check = [line for line in justfile.splitlines() if line.startswith("source-check:")]
    assert "just hygiene --fetch" in setup
    assert source_check == ['source-check: format-check lint contract-check docs-check (hygiene "--base" "origin/main")']
    assert "hygiene *args:\n" in justfile
    assert not (ROOT / "scripts" / "publication-hygiene.py").exists()
