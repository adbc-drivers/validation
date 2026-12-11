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

import typing

import pyarrow
import pytest

import adbc_drivers_validation.arrowjson as arrowjson
import adbc_drivers_validation.compare as compare
import adbc_drivers_validation.variant as variant


def test_compare_fields() -> None:
    f1 = pyarrow.field("a", pyarrow.int32(), nullable=True)
    f2 = pyarrow.field("b", pyarrow.int32(), nullable=True)
    f3 = pyarrow.field("a", pyarrow.int64(), nullable=True)
    f4 = pyarrow.field("a", pyarrow.int32(), nullable=False)
    f5 = pyarrow.field(
        "a",
        pyarrow.int32(),
        nullable=True,
        metadata={"key": "value"},
    )
    f6 = pyarrow.field(
        "a",
        pyarrow.int32(),
        nullable=True,
        metadata={"ARROW:extension:name": "value"},
    )
    f6 = pyarrow.ipc.read_schema(pyarrow.schema([f6]).serialize())[0]

    compare.compare_fields(f1, f1)
    compare.compare_fields(f2, f2)
    compare.compare_fields(f3, f3)
    compare.compare_fields(f4, f4)
    compare.compare_fields(f5, f5)
    compare.compare_fields(f6, f6)

    # it's OK for actual to have extra metadata compared to expected, but not
    # the other way around
    compare.compare_fields(f1, f5)
    with pytest.raises(AssertionError):
        compare.compare_fields(f5, f1)

    with pytest.raises(AssertionError):
        compare.compare_fields(f1, f2)
    with pytest.raises(AssertionError):
        compare.compare_fields(f1, f3)
    with pytest.raises(AssertionError):
        compare.compare_fields(f1, f4)
    with pytest.raises(AssertionError):
        compare.compare_fields(f1, f6)


def test_compare_fields_metadata() -> None:
    f = pyarrow.field("a", pyarrow.int32(), nullable=True, metadata={"key": "value"})

    f2 = pyarrow.field("a", pyarrow.int32(), nullable=True, metadata={})
    with pytest.raises(AssertionError):
        compare.compare_fields(f, f2)

    f2 = pyarrow.field("a", pyarrow.int32(), nullable=True, metadata={"key": "VALUE"})
    with pytest.raises(AssertionError):
        compare.compare_fields(f, f2)

    f2 = pyarrow.field(
        "a", pyarrow.int32(), nullable=True, metadata={"key": "value", "extra": "value"}
    )
    compare.compare_fields(f, f2)

    # extension field is always validated
    f2 = pyarrow.field(
        "a",
        pyarrow.int32(),
        nullable=True,
        metadata={"key": "value", "ARROW:extension:name": "value"},
    )
    with pytest.raises(AssertionError):
        compare.compare_fields(f, f2)


def test_compare_schemas_nullability() -> None:
    # Should ignore nullability
    s1 = pyarrow.schema([pyarrow.field("a", pyarrow.int32(), nullable=True)])
    s2 = pyarrow.schema([pyarrow.field("a", pyarrow.int32(), nullable=False)])
    compare.compare_schemas(s1, s2)


@pytest.mark.parametrize(
    "value, expected",
    [
        pytest.param(pyarrow.scalar(None), None, id="null"),
        pytest.param(
            pyarrow.scalar(3661, pyarrow.time32("s")),
            compare.NaiveTime(hour=1, minute=1, second=1, nanosecond=0),
            id="time32[s]",
        ),
        pytest.param(
            pyarrow.scalar(3661001, pyarrow.time32("ms")),
            compare.NaiveTime(hour=1, minute=1, second=1, nanosecond=1000000),
            id="time32[ms]",
        ),
        pytest.param(
            pyarrow.scalar(3661001001, pyarrow.time64("us")),
            compare.NaiveTime(hour=1, minute=1, second=1, nanosecond=1001000),
            id="time64[us]",
        ),
        pytest.param(
            pyarrow.scalar(3661001001001, pyarrow.time64("ns")),
            compare.NaiveTime(hour=1, minute=1, second=1, nanosecond=1001001),
            id="time64[ns]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("s")),
            "1970-01-01T00:00:01",
            id="timestamp[s]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("s", "UTC")),
            "1970-01-01T00:00:01Z",
            id="timestamp[s, UTC]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("s", "Asia/Tokyo")),
            "1970-01-01T09:00:01+09:00[Asia/Tokyo]",
            id="timestamp[s, Asia/Tokyo]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("s", "+09:00")),
            "1970-01-01T09:00:01+09:00",
            id="timestamp[s, +09:00]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("s", "-00:30")),
            "1969-12-31T23:30:01-00:30",
            id="timestamp[s, -00:30]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("ms")),
            "1970-01-01T00:00:00.001",
            id="timestamp[ms]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("ms", "UTC")),
            "1970-01-01T00:00:00.001Z",
            id="timestamp[ms, UTC]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("us")),
            "1970-01-01T00:00:00.000001",
            id="timestamp[us]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("us", "UTC")),
            "1970-01-01T00:00:00.000001Z",
            id="timestamp[us, UTC]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("ns")),
            "1970-01-01T00:00:00.000000001",
            id="timestamp[ns]",
        ),
        pytest.param(
            pyarrow.scalar(1, pyarrow.timestamp("ns", "UTC")),
            "1970-01-01T00:00:00.000000001Z",
            id="timestamp[ns, UTC]",
        ),
    ],
)
def test_scalar_to_py_smart(value: pyarrow.Scalar, expected: typing.Any) -> None:
    assert compare.scalar_to_py_smart(value) == expected


@pytest.mark.parametrize(
    "table, sort_keys, expected",
    [
        pytest.param(
            pyarrow.Table.from_pylist(
                [
                    {"idx": 1, "value": 0},
                    {"idx": 0, "value": 1},
                    {"idx": 2, "value": 2},
                ]
            ),
            [("idx", "descending")],
            pyarrow.Table.from_pylist(
                [
                    {"idx": 2, "value": 2},
                    {"idx": 1, "value": 0},
                    {"idx": 0, "value": 1},
                ]
            ),
            id="int",
        ),
        pytest.param(
            pyarrow.Table.from_pydict(
                {
                    "idx": pyarrow.opaque(pyarrow.int64(), "test", "").wrap_array(
                        pyarrow.array([1, 0, 2])
                    ),
                    "value": pyarrow.array([0, 1, 2]),
                }
            ),
            [("idx", "descending")],
            pyarrow.Table.from_pydict(
                {
                    "idx": pyarrow.opaque(pyarrow.int64(), "test", "").wrap_array(
                        pyarrow.array([2, 1, 0])
                    ),
                    "value": pyarrow.array([2, 0, 1]),
                }
            ),
            id="extension",
        ),
    ],
)
def test_sort_oblivious(
    table: pyarrow.Table, sort_keys: list, expected: pyarrow.Table
) -> None:
    result = compare.sort_oblivious(table, sort_keys)
    assert result.equals(expected)


def variant_field() -> pyarrow.Field:
    field = pyarrow.field(
        "res",
        pyarrow.struct(
            [
                pyarrow.field("metadata", pyarrow.binary(), nullable=False),
                pyarrow.field("value", pyarrow.binary(), nullable=True),
            ]
        ),
        nullable=True,
        metadata={
            "ARROW:extension:name": "arrow.parquet.variant",
            "ARROW:extension:metadata": "",
        },
    )
    return pyarrow.ipc.read_schema(pyarrow.schema([field]).serialize())[0]


def variant_table(values: list[typing.Any]) -> pyarrow.Table:
    rows = []
    for value in values:
        if value is None:
            rows.append({"res": None})
        else:
            metadata, encoded_value = value.to_variant_bytes()
            rows.append({"res": {"metadata": metadata, "value": encoded_value}})
    return pyarrow.Table.from_pylist(rows, schema=pyarrow.schema([variant_field()]))


def test_compare_variant_short_and_long_strings_not_equivalent() -> None:
    expected = variant_table([variant.VariantString("hello", force_long=False)])
    actual = variant_table([variant.VariantString("hello", force_long=True)])
    with pytest.raises(AssertionError, match="do not match") as excinfo:
        compare.compare_tables(expected, actual)

    assert "VariantString('hello', False)" in str(excinfo.value)
    assert "VariantString('hello', True)" in str(excinfo.value)


def test_compare_variant_int_widths_are_not_equivalent() -> None:
    expected = variant_table([variant.VariantInt8(42)])
    actual = variant_table([variant.VariantInt64(42)])

    with pytest.raises(
        AssertionError,
        match="(?s)VariantInt8\\(42\\).*VariantInt64\\(42\\)",
    ):
        compare.compare_tables(expected, actual)


def test_compare_variant_sql_null_differs_from_variant_null() -> None:
    expected = variant_table([None])
    actual = variant_table([variant.VariantNull()])

    with pytest.raises(AssertionError, match="(?s)None.*VariantNull"):
        compare.compare_tables(expected, actual)


@pytest.mark.parametrize(
    "encoded",
    [
        pytest.param(b"\x0c", id="int8"),
        pytest.param(b"\x20", id="decimal4_scale"),
        pytest.param(b"\x20\x02", id="decimal4_value"),
        pytest.param(b"\x50", id="uuid"),
    ],
)
def test_variant_truncated_fixed_size_values_raise_value_error(encoded: bytes) -> None:
    with pytest.raises(ValueError, match="truncated"):
        variant.parse_variant(b"\x01\x00\x00", encoded)


@pytest.mark.parametrize(
    "dtype", [pyarrow.float16(), pyarrow.float32(), pyarrow.float64()]
)
def test_compare_matching_nans(dtype: pyarrow.DataType) -> None:
    nan = float("nan")
    expected = pyarrow.chunked_array([[1, nan], [None, nan]], type=dtype)
    actual = pyarrow.chunked_array([[1], [nan, None, nan]], type=dtype)
    compare.compare_tables(pyarrow.table({"x": expected}), pyarrow.table({"x": actual}))


@pytest.mark.parametrize(
    "values,labels",
    [
        pytest.param([1, float("nan")], [0, 0], id="misplaced-nan"),
        pytest.param([None, 1], [0, 0], id="nan-vs-null"),
        pytest.param([0, 1], [0, 0], id="nan-vs-zero"),
        pytest.param([float("nan"), 2], [0, 0], id="different-finite-value"),
        pytest.param([float("nan"), 1], [0, 1], id="different-other-column"),
    ],
)
def test_compare_nan_mismatches(values: list[float | None], labels: list[int]) -> None:
    expected = pyarrow.table({"x": [float("nan"), 1], "label": [0, 0]})
    actual = pyarrow.table(
        {"x": pyarrow.array(values, type=pyarrow.float64()), "label": labels}
    )
    with pytest.raises(AssertionError, match="Tables do not match"):
        compare.compare_tables(expected, actual)


def test_dictionary_encodings() -> None:
    expected_array = pyarrow.DictionaryArray.from_arrays([0, None, 0], ["blue"])
    expected = pyarrow.table({"color": expected_array})
    indices = pyarrow.array([1, None, 1])
    equivalent = pyarrow.DictionaryArray.from_arrays(indices, ["red", "blue"])
    compare.compare_tables(expected, pyarrow.table({"color": equivalent}))

    different = pyarrow.DictionaryArray.from_arrays(indices, ["red", "green"])
    with pytest.raises(AssertionError, match="Tables do not match"):
        compare.compare_tables(expected, pyarrow.table({"color": different}))


@pytest.mark.parametrize("mode", ["dense", "sparse"])
def test_union_scalar_to_py_smart(mode: str) -> None:
    dtype = pyarrow.union(
        [pyarrow.field("a", pyarrow.int32()), pyarrow.field("b", pyarrow.int32())],
        mode,
        type_codes=[5, 2],
    )
    array = arrowjson.array_from_values(
        [{"type_code": 2, "value": 42}, {"type_code": 2, "value": None}],
        pyarrow.field("u", dtype),
    )
    assert compare.scalar_to_py_smart(array[0]) == {"type_code": 2, "value": 42}
    assert compare.scalar_to_py_smart(array[1]) is None
