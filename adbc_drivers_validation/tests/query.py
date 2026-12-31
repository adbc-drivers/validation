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

"""
Tests that involve running queries.

To use: import TestQuery and generate_tests, and from your own
pytest_generate_tests hook, call generate_tests.
"""

import typing

import adbc_driver_manager.dbapi
import pyarrow
import pytest

from adbc_drivers_validation import compare, model, utils
from adbc_drivers_validation.model import Query
from adbc_drivers_validation.utils import (
    execute_query_without_prepare,
    scoped_trace,
    setup_connection,
)


def generate_tests(
    all_quirks: list[model.DriverQuirks],
    metafunc: pytest.Metafunc,
    *,
    # Only value types that drivers widely support dictionary-encoded; pandas
    # categoricals of strings produce dictionary<values=large_string>.
    bind_dictionary_queries: set[str] = {"type/bind/string", "type/bind/large_string"},
    bind_stream_queries: set[str] = {"type/bind/string", "type/bind/large_string"},
) -> None:
    """Parameterize the tests in this module for the given driver."""
    if utils.generate_tests_by_marks(all_quirks, metafunc):
        return

    combinations = []
    bind_cases = {
        "test_query_bind_dictionary": bind_dictionary_queries,
        "test_query_bind_stream": bind_stream_queries,
        "test_query_bind_select": None,
        "test_query_bind_select_dictionary": bind_dictionary_queries,
        "test_query_bind_select_stream": bind_stream_queries,
    }

    for quirks in all_quirks:
        driver_param = f"{quirks.name}:{quirks.short_version}"

        flags = {
            "test_execute_schema": quirks.features.statement_execute_schema,
            "test_get_table_schema": quirks.features.connection_get_table_schema,
        }

        for query in quirks.query_set.queries.values():
            marks = []
            if metafunc.definition.name != "test_lint_query":
                marks.extend(query.pytest_marks_for_test(metafunc.definition.name))

            if (
                not quirks.features.statement_bind
                and isinstance(query.query, model.SelectQuery)
                and query.query.bind_query(quirks) is not None
            ):
                marks.append(pytest.mark.skip(reason="bind not supported"))

            if metafunc.definition.name in flags:
                if not isinstance(query.query, model.SelectQuery):
                    continue
                if not query.name.startswith("type/select/"):
                    # There's no need to repeat this test multiple times per type
                    continue
                if not flags[metafunc.definition.name]:
                    marks.append(pytest.mark.skip(reason="not implemented"))
            elif metafunc.definition.name == "test_query":
                if not isinstance(query.query, model.SelectQuery):
                    continue
            elif metafunc.definition.name in bind_cases:
                if not isinstance(query.query, model.SelectQuery):
                    continue
                if query.query.bind_query(quirks) is None:
                    continue
                cases = bind_cases[metafunc.definition.name]
                if cases is not None and query.name not in cases:
                    continue

            combinations.append(
                pytest.param(
                    driver_param, query, id=f"{driver_param}:{query.name}", marks=marks
                )
            )

    metafunc.parametrize(
        "driver,query",
        combinations,
        scope="module",
        indirect=["driver"],
    )


def _check_bound_result(
    cursor: adbc_driver_manager.dbapi.Cursor,
    expected: pyarrow.Table,
) -> None:
    handle, _ = cursor.adbc_statement.execute_query()
    with pyarrow.RecordBatchReader._import_from_c(handle.address) as reader:
        result = reader.read_all()
    # Bare parameters may have generated names and widened types. Some drivers
    # also infer a different type for a single NULL parameter.
    result = result.rename_columns(expected.column_names)
    compare.compare_tables(expected, result.cast(expected.schema))


_stream_cases = pytest.mark.parametrize(
    "batch_size,empty_batches",
    [
        pytest.param(None, False, id="single_batch"),
        pytest.param(2, False, id="multiple_batches"),
        pytest.param(2, True, id="multiple_batches_with_empty"),
    ],
)


def _stream_batches(
    data: pyarrow.Table, batch_size: int | None, empty_batches: bool
) -> list[pyarrow.RecordBatch]:
    assert data.num_rows > 1, "Stream bind tests require multiple parameter rows"
    batches = data.to_batches(max_chunksize=batch_size)
    if empty_batches:
        empty = batches[0].slice(0, 0)
        # Empty batches before, between, and after data must not end the stream.
        batches = [empty] + [part for batch in batches for part in (batch, empty)]

    return batches


def _dictionary_encode(data: pyarrow.Table) -> pyarrow.Table:
    return pyarrow.table(
        [column.dictionary_encode() for column in data.combine_chunks().columns],
        names=data.schema.names,
    )


def _check_bind_select(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
    query: Query,
    *,
    dictionary: bool = False,
    stream: tuple[int | None, bool] | None = None,
) -> None:
    assert isinstance(query.query, model.SelectQuery)
    data = query.query.bind_data()
    sql = driver.bind_select_query(query)
    with setup_connection(query, conn):
        for name in data.column_names:
            if name == "idx":  # Only used to order the INSERT round trip.
                continue
            expected = data.select([name]).combine_chunks()
            with conn.cursor() as cursor, driver.setup_statement(query, cursor):
                cursor.adbc_statement.set_sql_query(sql)
                if stream is None:
                    params = _dictionary_encode(expected) if dictionary else expected
                    for i, batch in enumerate(params.to_batches(max_chunksize=1)):
                        cursor.adbc_statement.bind(batch)
                        _check_bound_result(cursor, expected.slice(i, 1))
                else:
                    batches = _stream_batches(expected, *stream)
                    with pyarrow.RecordBatchReader.from_batches(
                        expected.schema, batches
                    ) as reader:
                        cursor.adbc_statement.bind_stream(reader)
                        _check_bound_result(cursor, expected)


class TestQuery:
    """Tests that involve running queries."""

    @pytest.fixture(scope="module")
    @classmethod
    def query_setup(
        cls,
        request: pytest.FixtureRequest,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        query: Query,
    ) -> typing.Generator[None, None, None]:
        """Run DDL for a query once across multiple subtests."""

        def setup_query() -> None:
            with setup_connection(query, conn):
                if driver.features.select_fixture_setup:
                    _setup_query(driver, conn, query)

        utils.retry_adbc_operation(setup_query, driver.is_retryable)
        yield

    def test_lint_query(
        self,
        driver: model.DriverQuirks,
        query: Query,
    ) -> None:
        query.lint()

    def test_query(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        query: Query,
        query_setup: None,
    ) -> None:
        subquery = query.query
        assert isinstance(subquery, model.SelectQuery)

        sql = subquery.query()
        expected_result = subquery.expected_result()

        with setup_connection(query, conn):
            bind = subquery.bind_query(driver)
            if bind:
                # TODO: also test binding only empty inputs
                data = subquery.bind_data().combine_chunks().to_batches()[0]
                with conn.cursor() as cursor:
                    cursor.adbc_statement.set_sql_query(bind)
                    cursor.adbc_statement.bind(data)
                    cursor.adbc_statement.execute_update()

            with conn.cursor() as cursor:
                with driver.setup_statement(query, cursor):
                    result = execute_query_without_prepare(cursor, sql)

        compare.compare_tables(expected_result, result, query.metadata())
        utils.assert_field_type_name(driver, "query", query, result.schema)

    def test_query_bind_dictionary(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        query: Query,
    ) -> None:
        """
        Bind the parameters of an existing case, dictionary-encoded.

        A driver that binds a plain column should accept the
        dictionary-encoded equivalent.
        """
        subquery = query.query
        assert isinstance(subquery, model.SelectQuery)

        bind = subquery.bind_query(driver)
        assert bind is not None

        encoded = _dictionary_encode(subquery.bind_data())

        with setup_connection(query, conn):
            # test_query has already bound the plain parameters into the table
            # that query_setup created, so start over from a clean one.
            if driver.features.select_fixture_setup:
                utils.retry_adbc_operation(
                    lambda: _setup_query(driver, conn, query),
                    driver.is_retryable,
                )

            with conn.cursor() as cursor:
                cursor.adbc_statement.set_sql_query(bind)
                cursor.adbc_statement.bind(encoded.to_batches()[0])
                cursor.adbc_statement.execute_update()

            with conn.cursor() as cursor:
                with driver.setup_statement(query, cursor):
                    with scoped_trace(f"query: {subquery.query()}"):
                        result = execute_query_without_prepare(cursor, subquery.query())

        compare.compare_tables(subquery.expected_result(), result, query.metadata())

    @_stream_cases
    def test_query_bind_stream(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        query: Query,
        batch_size: int | None,
        empty_batches: bool,
    ) -> None:
        """Bind a stream and consume all parameter batches in one execution."""
        subquery = query.query
        assert isinstance(subquery, model.SelectQuery)
        bind = subquery.bind_query(driver)
        assert bind is not None

        data = subquery.bind_data().combine_chunks()
        batches = _stream_batches(data, batch_size, empty_batches)

        with setup_connection(query, conn):
            if driver.features.select_fixture_setup:
                utils.retry_adbc_operation(
                    lambda: _setup_query(driver, conn, query), driver.is_retryable
                )

            with pyarrow.RecordBatchReader.from_batches(data.schema, batches) as stream:
                with conn.cursor() as cursor:
                    cursor.adbc_statement.set_sql_query(bind)
                    cursor.adbc_statement.bind_stream(stream)
                    cursor.adbc_statement.execute_update()

            with conn.cursor() as cursor:
                with driver.setup_statement(query, cursor):
                    result = execute_query_without_prepare(cursor, subquery.query())

        compare.compare_tables(subquery.expected_result(), result, query.metadata())

    def test_query_bind_select(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        query: Query,
    ) -> None:
        _check_bind_select(driver, conn, query)

    def test_query_bind_select_dictionary(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        query: Query,
    ) -> None:
        _check_bind_select(driver, conn, query, dictionary=True)

    @_stream_cases
    def test_query_bind_select_stream(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        query: Query,
        batch_size: int | None,
        empty_batches: bool,
    ) -> None:
        _check_bind_select(driver, conn, query, stream=(batch_size, empty_batches))

    def test_execute_schema(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        query: Query,
        query_setup: None,
    ) -> None:
        subquery = query.query
        assert isinstance(subquery, model.SelectQuery)
        sql = subquery.query()
        expected_schema = subquery.execute_schema()

        with setup_connection(query, conn):
            with conn.cursor() as cursor:
                with driver.setup_statement(query, cursor):
                    schema = cursor.adbc_execute_schema(sql)

        compare.compare_schemas(expected_schema, schema)
        utils.assert_field_type_name(driver, "execute_schema", query, schema)

    def test_get_table_schema(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        query: model.Query,
        query_setup: None,
    ) -> None:
        subquery = query.query
        assert isinstance(subquery, model.SelectQuery)
        expected_schema = subquery.catalog_schema()

        with setup_connection(query, conn):
            table_name = None
            md = query.metadata()
            table_name = md.setup.drop
            if not table_name:
                # XXX: rather hacky, but extract the table name from the SELECT query
                # that would normally be executed
                query_str = subquery.query().split()
                for i, word in enumerate(query_str):
                    if word.upper() == "FROM":
                        table_name = query_str[i + 1]
                        break

            assert table_name, "Could not determine table name"

            schema = conn.adbc_get_table_schema(table_name)

        # Ignore the first column which is normally used to sort the table
        schema = pyarrow.schema(list(schema)[1:])
        compare.compare_schemas(expected_schema, schema)
        utils.assert_field_type_name(driver, "get_table_schema", query, schema)

    def test_show_queries(
        self,
        driver: model.DriverQuirks,
        query: model.Query,
    ) -> None:
        """Print out basic query metadata for debugging/development."""
        print(query.name.ljust(30), ":", end=" ")
        if isinstance(query.query, model.IngestQuery):
            schema = query.query.expected_schema()
            field = schema[1]
            print(
                str(field.type).ljust(40),
                "=>",
                query.metadata().tags.sql_type_name,
            )
        elif isinstance(query.query, model.SelectQuery):
            schema = query.query.expected_schema()
            field = schema[0]
            if query.query.bind_path is not None:
                print(
                    str(field.type).ljust(40),
                    "=>",
                    query.metadata().tags.sql_type_name,
                )
            else:
                print(
                    (query.metadata().tags.sql_type_name or "(unset type name)").ljust(
                        40
                    ),
                    "=>",
                    field.type,
                )
        else:
            raise TypeError(type(query.query))


def _setup_query(
    driver: model.DriverQuirks,
    conn: adbc_driver_manager.dbapi.Connection,
    query: Query,
) -> None:
    subquery = query.query
    assert isinstance(subquery, model.SelectQuery)
    setup = subquery.setup_query()

    if setup:
        md = query.metadata()
        with conn.cursor() as cursor:
            # Avoid using the regular methods since we don't want to prepare()
            statements = []

            if drop := md.setup.drop:
                statements.append(driver.drop_table(table_name=drop))

            statements.extend(driver.split_statement(setup))
            for statement in statements:
                with scoped_trace(f"setup statement: {statement}"):
                    try:
                        cursor.adbc_statement.set_sql_query(statement)
                        cursor.adbc_statement.execute_update()
                    except adbc_driver_manager.Error as e:
                        # Some databases have no way to do DROP IF EXISTS
                        if driver.is_table_not_found(table_name=None, error=e):
                            continue
                        raise
