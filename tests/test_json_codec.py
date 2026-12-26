"""The JSON codec on the message path is the patched meteorjson fork, never upstream orjson.

orjson up to and including 3.13.0 (the latest release as of 2026-12-14) is affected by
PYSEC-2026-4403..4406, including defects in ``loads()``, which decodes every event body here.
meteorjson 3.13.0 is Trail of Bits' fork with those defects fixed and the same API.

Upstream orjson is no longer locked or shipped: ``uv.lock`` has no ``orjson`` package. Only the dev
group carries ``meteorjson-orjson``, a compatibility shim that serves the pinned parity reference,
which still imports orjson. These tests forbid a direct dependency, a locked ``orjson`` and
first-party use.
"""

from __future__ import annotations

import ast
import json
import re
import tomllib
from pathlib import Path
from typing import Any

import meteorjson
import pytest

import brainztableinator.brainztableinator as service


ROOT = Path(__file__).parent.parent
FIRST_PARTY_DIRS = ("brainztableinator", "tests", "scripts")

# A body and the text psycopg's `Jsonb` (stdlib `json.dumps`) sends to PostgreSQL for it. The
# expected texts were recorded from orjson 3.13.0 before the codec swap, so a decoder that
# changes a number's type or precision, a string or the key order changes what gets stored.
STORED_AS: list[tuple[bytes, str]] = [
    (
        b'{"b":1,"a":"Bj\\u00f6rk \xe2\x80\x93 \xe6\x97\xa5\xe6\x9c\xac","c":[null,false,true,0,-7]}',
        '{"b": 1, "a": "Bj\\u00f6rk \\u2013 \\u65e5\\u672c", "c": [null, false, true, 0, -7]}',
    ),
    (
        b'{"big":[9223372036854775807,18446744073709551615,18446744073709551616,-9223372036854775809]}',
        '{"big": [9223372036854775807, 18446744073709551615, 1.8446744073709552e+19, -9.223372036854776e+18]}',
    ),
    (
        b'{"f":[1.0,1,-0.0,1e3,1E-7,0.1,3.141592653589793238]}',
        '{"f": [1.0, 1, -0.0, 1000.0, 1e-07, 0.1, 3.141592653589793]}',
    ),
    (b'{"k":1,"k":2}', '{"k": 2}'),
    (b'{"e":"\\ud83c\\udfb5 \\u0000 \\/ \\t \\" \\\\"}', '{"e": "\\ud83c\\udfb5 \\u0000 / \\t \\" \\\\"}'),
    (
        b'{"m":[["member of band",1,"b",2.5,true],[[["deep",[4,["five"]]]]]],"empty":{},"none":[]}',
        '{"m": [["member of band", 1, "b", 2.5, true], [[["deep", [4, ["five"]]]]]], "empty": {}, "none": []}',
    ),
]


def _toml(name: str) -> dict[str, Any]:
    return tomllib.loads((ROOT / name).read_text())


def _requirement_name(spec: str) -> str:
    match = re.match(r"[A-Za-z0-9._-]+", spec)
    assert match, spec
    return match[0].lower()


def test_project_declares_the_patched_codec_not_orjson() -> None:
    project = _toml("pyproject.toml")
    groups = [project["project"]["dependencies"], *project["dependency-groups"].values()]
    names = {_requirement_name(spec) for group in groups for spec in group if isinstance(spec, str)}

    assert "orjson" not in names
    assert "meteorjson" in {_requirement_name(spec) for spec in project["project"]["dependencies"]}


def test_lock_has_no_upstream_orjson_and_keeps_the_test_only_shim() -> None:
    packages = _toml("uv.lock")["package"]
    names = {package["name"] for package in packages}

    assert "orjson" not in names
    assert {"meteorjson", "meteorjson-orjson"} <= names
    project = _toml("pyproject.toml")
    runtime = {_requirement_name(spec) for spec in project["project"]["dependencies"]}
    assert "meteorjson-orjson" not in runtime
    assert not any(spec.lower().startswith("meteorjson[orjson]") for spec in project["project"]["dependencies"])


def test_no_first_party_module_imports_orjson() -> None:
    offenders = []
    for directory in FIRST_PARTY_DIRS:
        for source in sorted((ROOT / directory).rglob("*.py")):
            for node in ast.walk(ast.parse(source.read_text(), filename=str(source))):
                if isinstance(node, ast.Import):
                    modules = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    modules = [node.module]
                else:
                    continue
                if any(module.split(".")[0] == "orjson" for module in modules):
                    offenders.append(f"{source.relative_to(ROOT)}:{node.lineno}")

    assert offenders == []


def test_message_path_decodes_with_meteorjson() -> None:
    assert service.loads is meteorjson.loads


@pytest.mark.parametrize(("body", "stored"), STORED_AS)
def test_stored_json_is_byte_identical_to_the_orjson_decode(body: bytes, stored: str) -> None:
    assert json.dumps(service.loads(body)) == stored


@pytest.mark.parametrize("body", [b"NaN", b'{"a":Infinity}', b'"\\ud800"', b'"\xff"', b'{"a":1,}', b""])
def test_bodies_orjson_rejected_are_still_rejected(body: bytes) -> None:
    with pytest.raises(json.JSONDecodeError):
        service.loads(body)


def test_decoding_keeps_every_distinct_key() -> None:
    body = {f"k{index}": index for index in range(4096)}

    assert service.loads(json.dumps(body).encode()) == body
