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

`just hygiene` is a repository extension: the recipe from automation's
[Run publication hygiene locally](https://github.com/groovemap-music/automation/blob/main/docs/interfaces.md#run-publication-hygiene-locally),
copied unchanged. It runs the scanner CI runs, at the commit `.github/workflows/ci.yml` pins
`reusable-ci.yml` to. `just setup` fetches that script (`just hygiene --fetch`) into the Git
directory; `just check` runs it offline over the worktree and every commit not on `origin/main`
(`just hygiene --base origin/main`). After a pin change, run `just setup` again; until then the
recipe exits 2.
