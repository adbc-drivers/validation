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
Tests of statement-level features.

To use: import TestStatement and generate_tests, and from your own
pytest_generate_tests hook, call generate_tests.
"""

import adbc_driver_manager.dbapi
import pyarrow
import pytest

from adbc_drivers_validation import model, utils


def generate_tests(
    all_quirks: list[model.DriverQuirks], metafunc: pytest.Metafunc
) -> None:
    """Parameterize the tests in this module for the given driver."""
    if utils.generate_tests_by_marks(all_quirks, metafunc):
        return

    marks = []
    combinations = []

    for quirks in all_quirks:
        driver_param = f"{quirks.name}:{quirks.short_version}"

        if (
            metafunc.definition.name == "test_parameter_execute"
            and not quirks.features.statement_bind
        ):
            marks.append(pytest.mark.skip("bind not supported"))

        if metafunc.definition.name == "test_parameter_schema":
            if not quirks.features.statement_bind:
                marks.append(pytest.mark.skip("bind not supported"))
            elif not quirks.features.statement_get_parameter_schema:
                marks.append(
                    pytest.mark.xfail(
                        raises=adbc_driver_manager.dbapi.NotSupportedError, strict=True
                    )
                )

        if (
            metafunc.definition.name == "test_prepare"
            and not quirks.features.statement_prepare
        ):
            marks.append(
                pytest.mark.xfail(
                    raises=adbc_driver_manager.dbapi.NotSupportedError, strict=True
                )
            )

        combinations.append(pytest.param(driver_param, id=driver_param, marks=marks))

    metafunc.parametrize(
        "driver",
        combinations,
        scope="module",
        indirect=["driver"],
    )


class TestStatement:
    @pytest.fixture(scope="module")
    @classmethod
    def sample_table(
        cls, driver: model.DriverQuirks, conn: adbc_driver_manager.dbapi.Connection
    ) -> str:
        table_name = "sample_table"
        quoted_name = driver.quote_identifier(table_name)
        with conn.cursor() as cursor:
            driver.try_drop_table(cursor, table_name=table_name)
            query = f"CREATE TABLE {quoted_name} (id INT, value VARCHAR)"
            query = driver.query_override("TestStatement.sample_table", query)
            cursor.adbc_statement.set_sql_query(query)
            cursor.adbc_statement.execute_update()
        return quoted_name

    @pytest.mark.requires_features(
        ["statement_execute_schema", "statement_fixture_setup"]
    )
    def test_execute_schema_noalias(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        sample_table: str,
    ) -> None:
        # Regression test for https://github.com/adbc-drivers/mssql/issues/7
        with conn.cursor() as cursor:
            query = f"SELECT id + 1 FROM {sample_table}"
            query = driver.query_override(
                "TestStatement.test_execute_schema_noalias", query
            )
            schema = cursor.adbc_execute_schema(query)
        assert len(schema) == 1

    def test_parameter_execute(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
    ) -> None:
        # N.B. no need to test execute_update since the regular bind tests
        # cover that
        parameters = pyarrow.RecordBatch.from_pydict({"0": [1, 2, 3, 4]})
        with conn.cursor() as cursor:
            query = driver.query_override(
                "TestStatement.test_parameter_execute",
                f"SELECT 1 + {driver.bind_parameter(1)}",
            )
            cursor.adbc_statement.set_sql_query(query)
            cursor.adbc_statement.bind(parameters)
            cursor.adbc_statement.prepare()
            handle, _ = cursor.adbc_statement.execute_query()
            result = pyarrow.RecordBatchReader._import_from_c(handle.address).read_all()
        assert result[0].to_pylist() == [2, 3, 4, 5]

    @pytest.mark.requires_features(
        ["statement_bind", "statement_prepare", "statement_fixture_setup"]
    )
    def test_parameter_null_typed(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
        sample_table: str,
    ) -> None:
        id_ = driver.quote_identifier("id")
        value = driver.quote_identifier("value")
        parameters = pyarrow.RecordBatch.from_pydict(
            {
                "0": pyarrow.array([7001], type=pyarrow.int64()),
                "1": pyarrow.nulls(1),
            }
        )
        with conn.cursor() as cursor:
            query = driver.query_override(
                "TestStatement.test_parameter_null_typed.insert",
                f"INSERT INTO {sample_table} ({id_}, {value}) "
                f"VALUES ({driver.bind_parameter(1)}, {driver.bind_parameter(2)})",
            )
            cursor.adbc_statement.set_sql_query(query)
            cursor.adbc_statement.prepare()
            cursor.adbc_statement.bind(parameters)
            cursor.adbc_statement.execute_update()

        with conn.cursor() as cursor:
            query = driver.query_override(
                "TestStatement.test_parameter_null_typed",
                f"SELECT {value} FROM {sample_table} WHERE {id_} = 7001",
            )
            cursor.adbc_statement.set_sql_query(query)
            handle, _ = cursor.adbc_statement.execute_query()
            result = pyarrow.RecordBatchReader._import_from_c(handle.address).read_all()
        assert result[0].to_pylist() == [None]

    def test_parameter_schema(
        self, driver: model.DriverQuirks, conn: adbc_driver_manager.dbapi.Connection
    ) -> None:
        with conn.cursor() as cursor:
            query = driver.query_override(
                "TestStatement.test_parameter_schema::1",
                f"SELECT 1 + {driver.bind_parameter(1)}",
            )
            cursor.adbc_statement.set_sql_query(query)
            cursor.adbc_statement.prepare()
            handle = cursor.adbc_statement.get_parameter_schema()
            schema = pyarrow.Schema._import_from_c(handle.address)
            assert len(schema) == 1

        with conn.cursor() as cursor:
            query = driver.query_override(
                "TestStatement.test_parameter_schema::2",
                f"SELECT 1 + {driver.bind_parameter(1)} + {driver.bind_parameter(2)}",
            )
            cursor.adbc_statement.set_sql_query(query)
            cursor.adbc_statement.prepare()
            handle = cursor.adbc_statement.get_parameter_schema()
            schema = pyarrow.Schema._import_from_c(handle.address)
            assert len(schema) == 2

    def test_prepare(
        self, driver: model.DriverQuirks, conn: adbc_driver_manager.dbapi.Connection
    ) -> None:
        with conn.cursor() as cursor:
            query = driver.query_override("TestStatement.test_prepare", "SELECT 1")
            cursor.adbc_statement.set_sql_query(query)
            cursor.adbc_statement.prepare()

    def test_transaction_toggle(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
    ) -> None:
        if not driver.features.connection_transactions:
            pytest.skip("Driver does not support transactions")

        assert conn.adbc_connection.get_option("adbc.connection.autocommit") == "true"

        with pytest.raises(conn.ProgrammingError):
            conn.adbc_connection.commit()

        with pytest.raises(conn.ProgrammingError):
            conn.adbc_connection.rollback()

        conn.adbc_connection.set_options(**{"adbc.connection.autocommit": False})
        assert conn.adbc_connection.get_option("adbc.connection.autocommit") == "false"

        with conn.cursor() as cursor:
            query = driver.query_override(
                "TestStatement.test_transaction_toggle", "SELECT 1"
            )
            cursor.execute(query)
            cursor.fetchall()

        conn.adbc_connection.rollback()
        conn.adbc_connection.commit()

        conn.adbc_connection.set_options(**{"adbc.connection.autocommit": True})
        assert conn.adbc_connection.get_option("adbc.connection.autocommit") == "true"

    @pytest.mark.requires_features(["statement_fixture_setup"])
    def test_rows_affected(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
    ) -> None:
        table_name = "test_rows_affected"
        with conn.cursor() as cursor:
            quoted_name = driver.quote_identifier(table_name)

            def create_table() -> int:
                # A retryable error may follow a CREATE that actually took
                # effect, so drop the table again on every attempt.
                driver.try_drop_table(cursor, table_name=table_name)
                cursor.adbc_statement.set_sql_query(
                    driver.query_override(
                        "TestStatement.test_rows_affected.create_table",
                        f"CREATE TABLE {quoted_name} (id INT)",
                    )
                )
                return cursor.adbc_statement.execute_update()

            rows_affected = utils.retry_adbc_operation(
                create_table, driver.is_retryable
            )

            if (
                driver.features.statement_rows_affected
                and driver.features.statement_rows_affected_ddl
            ):
                assert rows_affected == 0
            else:
                assert rows_affected == -1

            cursor.adbc_statement.set_sql_query(
                driver.query_override(
                    "TestStatement.test_rows_affected.insert",
                    f"INSERT INTO {quoted_name} (id) VALUES (1)",
                )
            )
            rows_affected = cursor.adbc_statement.execute_update()
            if driver.features.statement_rows_affected:
                if driver.features.quirk_statement_rows_affected_dml_returns_zero:
                    assert rows_affected == 0
                else:
                    assert rows_affected == 1
            else:
                assert rows_affected == -1

            cursor.adbc_statement.set_sql_query(
                driver.query_override(
                    "TestStatement.test_rows_affected.update",
                    f"UPDATE {quoted_name} SET id = id + 1 WHERE id = 1",
                )
            )
            rows_affected = cursor.adbc_statement.execute_update()
            if driver.features.statement_rows_affected:
                if driver.features.quirk_statement_rows_affected_dml_returns_zero:
                    assert rows_affected == 0
                else:
                    assert rows_affected == 1
            else:
                assert rows_affected == -1

            cursor.adbc_statement.set_sql_query(
                driver.query_override(
                    "TestStatement.test_rows_affected.delete",
                    f"DELETE FROM {quoted_name} WHERE id = 2",
                )
            )
            rows_affected = cursor.adbc_statement.execute_update()
            if driver.features.statement_rows_affected:
                if driver.features.quirk_statement_rows_affected_dml_returns_zero:
                    assert rows_affected == 0
                else:
                    assert rows_affected == 1
            else:
                assert rows_affected == -1

            driver.try_drop_table(cursor, table_name=table_name)

    def test_nonascii_queries(
        self,
        driver: model.DriverQuirks,
        conn: adbc_driver_manager.dbapi.Connection,
    ) -> None:
        text = "Hello, 世界 🚀"
        query = f"SELECT '{text}' AS greeting"
        query = driver.query_override("TestStatement.test_nonascii_queries", query)
        with conn.cursor() as cursor:
            cursor.adbc_statement.set_sql_query(query)
            handle, _ = cursor.adbc_statement.execute_query()
            result = pyarrow.RecordBatchReader._import_from_c(handle.address).read_all()
        assert result[0][0].as_py() == text
