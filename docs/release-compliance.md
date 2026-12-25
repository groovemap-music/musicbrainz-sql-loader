# Release compliance

The repository gate is credential-free and does not contact a deployment. `just check`
verifies formatting, linting, types, tests and coverage, promoted catalog and schema
contracts, immutable automation, package construction and installation, MIT metadata,
complete Git and worktree secret scans, publication hygiene, and version consistency. `just audit` adds the
current network-backed Python vulnerability audit.

`just image` builds the repository-named `musicbrainz-sql-loader:local` image, checks the
installed service import, proves that the image runs as numeric user and group
`1000:1000`, and checks that the image's installed distributions are exactly the `--no-dev`
set in `uv.lock` (no distribution missing, extra, or at another version) with a clean
`pip check`.

The image resolves no Python dependencies of its own. `just prepare-runtime-wheel` exports the
locked third-party set with hashes, and builds the `groovemap-runtime` wheel from the locked
commit and the loader wheel. The Dockerfile installs the export with `--require-hashes` from
binary wheels only, then the two first-party wheels with `--no-deps`. `just install-check`
installs the same way. A tagged release publishes one multi-platform index holding native
`linux/amd64` and `linux/arm64` images. Each platform job runs only `just setup` and
`just prepare-runtime-wheel` before building, so the Dockerfile must not copy anything that
`just release-dry-run` produces. `just release-dry-run` creates the wheel and source distribution, SHA-256
checksums, a CycloneDX SBOM, third-party notices, and provenance bound to the exact source
revision. Neither command uploads a package, creates a tag, or changes repository settings.

The first-party package is MIT licensed. The release gate verifies tracked license and
package metadata and inventories runtime and development dependency licenses with
`pip-licenses`. Dependency vulnerabilities are evaluated from the Python 3.14 locked graph
with `pip-audit` before a release is approved.

The CI caller pins the organization Automation workflows and `python-libraries` dependency
to immutable commits. Every pull request author, including Dependabot, runs the same required
job graph. Releases remain tag-only, and no Renovate workflow is active.

Publication remains a separate infrastructure decision. Complete reachable-history and
secret scans, a clean reviewed commit, successful hosted CI, and explicit operator approval
are required before any visibility change. Tags, packages, and container publication require
their own approval.

## Publication hygiene

`just hygiene` is a repository extension: automation's
[Run publication hygiene locally](https://github.com/groovemap-music/automation/blob/main/docs/interfaces.md#run-publication-hygiene-locally)
recipe, with one change: the pin is read, and verified, by `scripts/check_automation_pin.py` instead of a `sed` line.
It runs the scanner CI runs, at the commit `.github/workflows/ci.yml` pins `reusable-ci.yml` to. `just setup`
fetches that script (`just hygiene --fetch`) into the Git directory, after the verifier has confirmed the pin is the
commit its release tag names; `just check` runs it offline over the worktree and every commit not on `origin/main`
(`just hygiene --base origin/main`). After a pin change, run `just setup` again; until then the recipe exits 2.

## Automation pins

Every `groovemap-music/automation` reference under `.github/workflows` reads exactly
`uses: groovemap-music/automation/.github/workflows/<file>.yml@<40 lowercase hex> # vX.Y.Z`, so Dependabot can move it
release by release. The SHA is not asserted anywhere in the repository, so a Dependabot bump needs no test edit. See
[Verifying that a pin is the release it names](https://github.com/groovemap-music/automation/blob/main/docs/interfaces.md).

`scripts/check_automation_pin.py` guards the pins and fails closed:

- Offline (`just automation-pin-shape`, part of `just check`): any line that names the repository in another shape is an
  error, and so are a backslash, a bare CR, control characters or Unicode line separators in a workflow file, and quoted,
  flow, anchored or `?`-key `uses:` syntax. Workflow files cannot hold backslashes, even in `run:` bodies.
- With the network (`just automation-pin`, and `just hygiene --fetch`): `git ls-remote` on the automation repository's own
  tag refs must show the pinned SHA as the commit `# vX.Y.Z` peels to (the `^{}` line for an annotated tag, the tag line
  for a lightweight one). A missing tag fails. The SHA itself is never resolved, which would also resolve fork commits.
  The hygiene script is fetched only at a verified SHA.

CI runs the network check as its own caller-owned job, **Automation pin**, next to the reusable `required` job: plain
`runs-on`, `contents: read`, no secrets, only `actions/checkout` with `persist-credentials: false`, and the runner's own
`python3`. Nothing goes through `check-command` or `setup-command`. `.github/workflows/` and the verifier have explicit
`.github/CODEOWNERS` entries.

**Operator action:** add `Automation pin` to the required status checks of the repository ruleset. Until then the job runs
but does not block a merge.
