import re

import ibis
import polars as pl
import pytest

from polars_to_ibis import convert_polars_to_ibis, scan_database
from polars_to_ibis._parse import tags
from polars_to_ibis._parse.table_handlers import update_polars_to_ibis

from .config_parser import BaseParserScenario, input_data, parser_scenarios
from .utils import backend_names, exporters, get_connection


def sort_keys(unsorted_dict):
    # We want to make sure the expected types returned, not just values,
    # but we don't care about key order.
    dict_str = str({k: unsorted_dict[k] for k in sorted(unsorted_dict.keys())})
    return re.sub(r"nan([^ ])", r"nan ± ???\1", dict_str)


@pytest.mark.parametrize(
    "scenario",
    parser_scenarios,
    ids=lambda scenario: f"{scenario.category}-{scenario.expression}",
)
@pytest.mark.parametrize("backend_name", backend_names)
@pytest.mark.parametrize("exporter_key", exporters.keys())  # type: ignore
def test_parser_scenarios(
    scenario: BaseParserScenario,
    backend_name: str,
    exporter_key: str,
):
    keys = [backend_name, exporter_key]

    # Just in polars, no database involved, does the scenario have the expected output?
    frames_from_scenario = {"lf": pl.LazyFrame(input_data[scenario.category])}

    polars_output = scenario.assert_error_or_return_value(
        "polars_errors",
        *keys,
        lambda: scenario.run(frames_from_scenario).collect().to_dict(as_series=False),
    )
    assert polars_output == scenario.expected_output, "Typo in scenario?"

    # Set up target database, with data:
    table_name = "default_table"
    input_df = pl.DataFrame(input_data[scenario.category])
    backend = getattr(ibis, backend_name)

    connection = scenario.assert_error_or_return_value(
        "connection_errors",
        *keys,
        lambda: get_connection(input_df, table_name=table_name, backend=backend),
    )

    frames_from_db = {"lf": scan_database(connection, table_name)}
    lf = scenario.run(frames_from_db)

    ibis_table = scenario.assert_error_or_return_value(
        "convert_errors",
        *keys,
        lambda: convert_polars_to_ibis(lf, table_name, backend=backend),
    )

    # Run query on target database:
    export = exporters[exporter_key]  # type: ignore
    actual_output = scenario.assert_error_or_return_value(
        "backend_errors",
        *keys,
        lambda: export(connection, ibis_table),  # type: ignore
    )

    connection.disconnect()

    TOLERANCE = "tolerance"
    ALT_PASS = "alt_pass"
    ALT_XFAIL = "alt_xfail"
    tolerance = getattr(scenario, TOLERANCE)
    alt_pass = scenario.get_with_keys(ALT_PASS, *keys)
    alt_xfail = scenario.get_with_keys(ALT_XFAIL, *keys)

    # alt_pass and alt_xfail dicts can both be given for a scenario,
    # but only one should apply for a given set of parameters.
    assert (
        sum(
            int(field is not None and field != 0)
            for field in [tolerance, alt_pass, alt_xfail]
        )
        <= 1
    ), (
        f"{TOLERANCE} ({tolerance}), {ALT_PASS} ({alt_pass}), "
        f"and {ALT_XFAIL} ({alt_xfail}) are mutually exclusive"
    )

    # Check if result is what we expect:
    if tolerance:
        assert_approx_equal(
            actual_output,  # type: ignore
            scenario.expected_output,
            tolerance,
            f"Via ibis, {backend_name} does not produce output within {tolerance}",
        )
    else:
        expected_output = alt_pass or alt_xfail or scenario.expected_output

        assert sort_keys(actual_output) == sort_keys(expected_output), (
            f"Via ibis, {backend_name}+{exporter_key} does not produce expected output"
        )

        if alt_xfail:
            pytest.xfail("Results as expected, but definitely not correct!")


def assert_approx_equal(
    actual: dict[str, list[float | str]],
    expected: dict[str, list[float | str]],
    tolerance: float,
    message: str,
):
    any_not_equal = False
    for key in actual.keys() | expected.keys():
        actual_col = actual[key]
        expected_col = expected[key]
        assert actual_col == pytest.approx(expected_col, abs=tolerance), (
            f"{message} on {key}"
        )  # type: ignore
        any_not_equal |= actual_col != expected_col
    assert any_not_equal, "All are equal; approx not needed"


@pytest.mark.parametrize(
    "polars_plan,expected_error",
    [
        (
            {},
            "Expected single-key tagged dict",
        ),
        (
            {tags.table.SCAN: {}},
            "Unsupported Scan",
        ),
        (
            {tags.table.SCAN: {"df": {}, "schema": {}}},
            "Unsupported Scan",
        ),
    ],
    ids=lambda plan: str(plan),
)
def test_unexpected_payloads(polars_plan, expected_error):
    with pytest.raises(Exception, match=re.escape(expected_error)):
        update_polars_to_ibis(polars_plan, None, ibis.backends.sqlite)


@pytest.mark.parametrize("backend_name", backend_names)
@pytest.mark.parametrize("values", [[1, None, 3], []], ids=["nonempty", "empty"])
@pytest.mark.parametrize(
    "expr",
    [
        pl.len().cast(pl.Int64),
        pl.len().cast(pl.Int64, strict=False),
        pl.len().cast(pl.Int64).alias("n"),
    ],
    ids=["cast", "nonstrict_cast", "aliased_cast"],
)
def test_cast_len(backend_name, values, expr):
    frame = pl.DataFrame({"ints": pl.Series(values, dtype=pl.Int64)})
    expected = frame.select(expr)
    backend = getattr(ibis, backend_name)
    connection = get_connection(frame, table_name="cast_len", backend=backend)
    try:
        lf = scan_database(connection, "cast_len").select(expr)
        table = convert_polars_to_ibis(lf, "cast_len", backend=backend)
        actual = connection.to_polars(table)
        assert actual.to_dict(as_series=False) == expected.to_dict(as_series=False)
        assert actual.schema == expected.schema
    finally:
        connection.disconnect()


requires_quantile_ir = pytest.mark.skipif(
    pl.__version__ == "1.41.2",
    reason="This Polars release uses an unsupported quantile IR",
)


@requires_quantile_ir
@pytest.mark.parametrize(
    "backend_name",
    ["duckdb", pytest.param("postgres", marks=pytest.mark.extra_install)],
)
@pytest.mark.parametrize("quantile", [0.0, 0.25, 0.5, 0.75, 1.0])
@pytest.mark.parametrize("dtype", [pl.Float32, pl.Float64, pl.Int32])
def test_nearest_quantile_uses_an_observed_value(backend_name, quantile, dtype):
    frame = pl.DataFrame(
        {
            "cohort": ["odd"] * 4 + ["even"] * 4 + ["one"] * 2 + ["empty"] * 2,
            "score": pl.Series(
                [3, 5, 9, None, 1, 2, 2, 4, 7, None, None, None], dtype=dtype
            ),
        }
    )
    backend = getattr(ibis, backend_name)
    table_name = "nearest_quantile"
    connection = get_connection(frame, table_name=table_name, backend=backend)
    stat = pl.col("score").cast(dtype).quantile(quantile, "nearest")
    try:
        source = scan_database(connection, table_name)
        for cohort in ("odd", "even", "one", "empty", "missing"):
            selected = pl.col("cohort") == cohort
            query = source.filter(selected).select(stat)
            converted = convert_polars_to_ibis(query, table_name, backend=backend)
            actual = connection.to_polars(converted)
            expected = frame.filter(selected).select(stat)
            assert actual.schema == expected.schema
            assert actual.to_dict(as_series=False) == expected.to_dict(as_series=False)
    finally:
        connection.disconnect()


@requires_quantile_ir
@pytest.mark.parametrize(
    ("dtype", "quantile", "error_type", "message"),
    [
        (pl.Float64, -0.01, ValueError, "Quantile must be between 0 and 1"),
        (pl.Float64, 1.01, ValueError, "Quantile must be between 0 and 1"),
        (pl.String, 0.5, TypeError, "Nearest quantile requires a numeric expression"),
    ],
)
def test_nearest_quantile_rejects_unsupported_input(
    dtype, quantile, error_type, message
):
    source = pl.LazyFrame(schema={"value": dtype})
    query = source.select(pl.col("value").quantile(quantile, "nearest"))
    with pytest.raises(error_type, match=message):
        convert_polars_to_ibis(query, "measurements", backend=ibis.duckdb)
