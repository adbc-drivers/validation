# Copyright (c) 2025-2026 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
import os
import subprocess
import sys
from pathlib import Path

import pyarrow
import pytest

from adbc_drivers_validation import model, query_metadata


def test_txtcase_empty(tmp_path: Path) -> None:
    with (tmp_path / "query.txtcase").open("w") as f:
        f.write("\n")

    with pytest.raises(ValueError, match="unknown query type"):
        model.QuerySet.load(tmp_path)


def test_txtcase_select(tmp_path: Path) -> None:
    with (tmp_path / "query.txtcase").open("w") as f:
        f.write(
            """
// part: metadata
[tags]
sql-type-name = "INT"

// part: query
SELECT 1

// part: expected_schema
{
    "format": "+s",
    "children": [
        {
            "name": "$0",
            "format": "i",
            "flags": ["nullable"]
        }
    ]
}

// part: expected
{"$0": 1}
"""
        )

    query_set = model.QuerySet.load(tmp_path)
    assert list(query_set.queries) == ["query"]
    query = query_set.queries["query"]

    assert query.metadata() == query_metadata.QueryMetadata.model_validate(
        {"tags": {"sql-type-name": "INT"}}
    )
    assert isinstance(query.query, model.SelectQuery)
    assert query.query.setup_query() is None
    assert query.query.query().strip() == "SELECT 1"
    assert query.query.expected_schema() == pyarrow.schema([("$0", pyarrow.int32())])
    assert query.query.expected_result().to_pylist() == [{"$0": 1}]


def test_txtcase_override(tmp_path: Path) -> None:
    (tmp_path / "base").mkdir()
    (tmp_path / "over").mkdir()

    contents = """
// part: metadata
[tags]
sql-type-name = "INT"

// part: query
SELECT 1

// part: expected_schema
{
    "format": "+s",
    "children": [
        {
            "name": "$0",
            "format": "i",
            "flags": ["nullable"]
        }
    ]
}

// part: expected
{"$0": 1}
"""

    with (tmp_path / "base/query1.txtcase").open("w") as f:
        f.write(contents)

    with (tmp_path / "base/query2.txtcase").open("w") as f:
        f.write(contents)

    with (tmp_path / "over/query1.txtcase").open("w") as f:
        f.write(
            """
// part: metadata
[tags]
partial-support = true

// part: expected
{"$0": 2}
"""
        )

    with (tmp_path / "over/query3.txtcase").open("w") as f:
        f.write(contents)

    base = model.QuerySet.load(tmp_path / "base")
    assert list(base.queries) == ["query1", "query2"]
    query_set = model.QuerySet.load(tmp_path / "over", parent=base)
    assert list(query_set.queries) == ["query1", "query2", "query3"]
    query = query_set.queries["query1"]

    assert query.metadata() == query_metadata.QueryMetadata.model_validate(
        {"tags": {"partial-support": True, "sql-type-name": "INT"}}
    )
    assert isinstance(query.query, model.SelectQuery)
    assert query.query.setup_query() is None
    assert query.query.query().strip() == "SELECT 1"
    assert query.query.expected_schema() == pyarrow.schema([("$0", pyarrow.int32())])
    assert query.query.expected_result().to_pylist() == [{"$0": 2}]


def test_load_queries() -> None:
    model.base_query_set()


def test_queries_quality(subtests: pytest.Subtests) -> None:
    # Lint quality of tests

    # this is also checked at runtime (which we have to do to catch
    # overrides), but this helps to catch things early
    for query in model.base_query_set().queries.values():
        with subtests.test(name=query.name):
            query.lint()


@pytest.mark.parametrize("union_format", ["+us:0,1", "+ud:0,1"])
@pytest.mark.parametrize("integer, string", [(1, None), (None, "x"), (1, "x")])
def test_union_null_lint(
    tmp_path: Path, union_format: str, integer: int | None, string: str | None
) -> None:
    directory = tmp_path / "type" / "select"
    directory.mkdir(parents=True)
    field = {
        "name": "res",
        "format": union_format,
        "children": [
            {"name": "i", "format": "i", "flags": ["nullable"]},
            {"name": "s", "format": "u", "flags": ["nullable"]},
        ],
    }
    rows = [
        json.dumps({"res": {"type_code": code, "value": value}})
        for code, value in enumerate([integer, string])
    ]
    (directory / "union.txtcase").write_text(
        "// part: metadata\n[tags]\nsql-type-name = 'UNION'\n"
        "// part: query\nSELECT res FROM t\n"
        "// part: expected_schema\n"
        + json.dumps({"format": "+s", "children": [field]})
        + "\n// part: expected\n"
        + "\n".join(rows)
    )
    query = model.QuerySet.load(tmp_path).queries["type/select/union"]
    if integer is None or string is None:
        query.lint()
    else:
        with pytest.raises(AssertionError, match="does not test NULL values"):
            query.lint()


# Regression test for https://github.com/adbc-drivers/validation/issues/353
@pytest.mark.parametrize("layout", ["txtcase", "split"])
def test_load_utf8_query(tmp_path: Path, layout: str) -> None:
    parts = [
        ("query", ".sql", "SELECT 'thé' AS été"),
        (
            "expected_schema",
            ".schema.json",
            '{"format":"+s","children":[{"name":"été","format":"u","flags":["nullable"]}]}',
        ),
        ("expected", ".json", '{"été":"thé"}'),
    ]
    if layout == "txtcase":
        contents = "".join(f"// part: {part}\n{value}\n" for part, _, value in parts)
        (tmp_path / "query.txtcase").write_text(contents, encoding="utf-8")
    else:
        for _, extension, value in parts:
            (tmp_path / f"query{extension}").write_text(value, encoding="utf-8")

    # UTF-8 mode and locale coercion are configured at interpreter startup.
    env = {**os.environ, "PYTHONUTF8": "0", "LC_ALL": "C", "PYTHONCOERCECLOCALE": "0"}
    script = r"""
import sys
from pathlib import Path
from adbc_drivers_validation.model import QuerySet

query = QuerySet.load(Path(sys.argv[1])).queries["query"].query
field = "\u00e9t\u00e9"
value = "th\u00e9"
assert query.query().strip() == f"SELECT '{value}' AS {field}"
assert query.expected_schema().names == [field]
assert query.expected_result().to_pylist() == [{field: value}]
"""
    subprocess.run([sys.executable, "-c", script, str(tmp_path)], env=env, check=True)
