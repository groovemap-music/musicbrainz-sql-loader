"""Verify promoted contracts, generated binding, and immutable dependency pins."""

import json
import tomllib
from hashlib import sha256
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PERSISTENCE_PRODUCER_COMMIT = "149f5d42e3bc554655f68c2ffc81f22742331d71"
SCHEMA_TESTED_RUNTIME_COMMIT = "a81314453ac6d72870d415567d0fac330e5a9278"
APPLICATION_RUNTIME_COMMIT = "a7d41d06190426cb0394cc72a5a48cb9ae63c73f"


def digest(path: Path) -> str:
    """Return the hexadecimal SHA-256 digest for a file."""
    return sha256(path.read_bytes()).hexdigest()


catalog_source = json.loads((ROOT / "contracts/catalog-events/v1/source.json").read_text())
persistence_source = json.loads((ROOT / "contracts/persistence/v1/source.json").read_text())
compatibility = json.loads((ROOT / "contracts/persistence/v1/compatibility.json").read_text())
runtime_compatibility = json.loads((ROOT / "contracts/runtime/compatibility.json").read_text())
lockfile = (ROOT / "uv.lock").read_text()
with (ROOT / "pyproject.toml").open("rb") as source:
    pyproject = tomllib.load(source)

assert digest(ROOT / "contracts/catalog-events/v1/contract.json") == catalog_source["contract_sha256"]
assert digest(ROOT / "brainztableinator/catalog_contract.py") == catalog_source["binding_sha256"]
assert digest(ROOT / "contracts/persistence/v1/compatibility.json") == persistence_source["contract_sha256"]
assert persistence_source["producer_commit"] == PERSISTENCE_PRODUCER_COMMIT
assert compatibility["contract"] == "groovemap.persistence"
assert compatibility["version"] == 1
assert "property_graph" not in compatibility["graph_schema"]
assert compatibility["application_runtime"]["tested_version"] == "0.1.0"
# This is the schema owner's immutable historical test pin, not the loader's active pin.
assert compatibility["application_runtime"]["tested_commit"] == SCHEMA_TESTED_RUNTIME_COMMIT
runtime_source = pyproject["tool"]["uv"]["sources"]["groovemap-runtime"]
assert runtime_source["rev"] == APPLICATION_RUNTIME_COMMIT
assert runtime_compatibility["runtime_commit"] == APPLICATION_RUNTIME_COMMIT
assert runtime_compatibility["producer_contract_commit"] == catalog_source["producer_commit"]
assert APPLICATION_RUNTIME_COMMIT in pyproject["tool"]["uv"]["override-dependencies"][0]
assert f"python-libraries.git?rev={APPLICATION_RUNTIME_COMMIT}#{APPLICATION_RUNTIME_COMMIT}" in lockfile
# The dependency line is hidden from uv's resolver by the override, so compare it with the lock here.
runtime_requirement = [line for line in pyproject["project"]["dependencies"] if line.startswith("groovemap-runtime")]
assert len(runtime_requirement) == 1
assert f'name = "groovemap-runtime"\nversion = "{runtime_requirement[0].rsplit("==", 1)[1]}"\n' in lockfile
