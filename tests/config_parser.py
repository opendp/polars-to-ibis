"""
Only those parts of Polars API which are exercised below are implemented,
and even in that narrow scope you'll see a number of quirks.
"""

import dataclasses
import math
from abc import ABC, abstractmethod
from typing import Any

import polars as pl
from pytest import approx

from .utils import BaseScenario

# Lower-case so we can just paste test output back into tests.
nan = approx(math.nan, nan_ok=True)
inf = math.inf

input_data = {
    "numeric": {
        "ints": [1, 2, 3, 4],
        "floats": [0.1, 0.2, 0.3, 0.4],
    },
    "sorting": {
        "ints": [9, 9, 1, 1],
        "strs": ["Z", "A", "B", "C"],
    },
    "grouping": {
        "keys": [0, 0, 1, 1],
        "values": [1, 2, 3, 4],
    },
    "triangle": {
        "keys": [1, 2, 2, 3, 3, 3, 4, 4, 4, 4],
    },
    "select": {
        "ints": [1, 2, 3],
        "strs": ["A", "B", "C"],
        "bools": [True, True, True],
        "bytes": [b"C", b"B", b"C"],
    },
    "hundred": {"ints": list(range(101))},
    "nan_null_inf": {
        "nan": [0.0, float("nan")],
        "null": [0.0, None],
        "inf": [0.0, float("inf")],
    },
    "weird_numbers": {
        "str": ["zero", "none", "inf", "nan"],
        "num": [0.0, None, inf, math.nan],
        # The "nan" global is only for test assertions.
    },
    "nullable_comparison": {
        "row_id": [1, 2, 3, 4, 5, 6, 7],
        "lhs": [0, 2, 2, 5, None, 7, None],
        "rhs": [2, 2, 5, 2, None, None, 7],
    },
    "weird_booleans": {
        "str": ["true", "false", "none"],
        "bool": [True, False, None],
    },
}

Results = dict[str, list[Any]]


@dataclasses.dataclass
class BaseParserScenario(ABC, BaseScenario):
    category: str
    expression: str
    expected_output: Results
    polars_errors: dict[str, str] = dataclasses.field(default_factory=dict)  # type: ignore
    convert_errors: dict[str, str] = dataclasses.field(default_factory=dict)  # type: ignore
    connection_errors: dict[str, str] = dataclasses.field(default_factory=dict)  # type: ignore
    backend_errors: dict[str, str] = dataclasses.field(default_factory=dict)  # type: ignore
    alt_pass: dict[str, Results] = dataclasses.field(default_factory=dict)  # type: ignore
    alt_xfail: dict[str, Results] = dataclasses.field(default_factory=dict)  # type: ignore
    tolerance: float = 0

    @abstractmethod
    def run(self, named_frames): ...


class EvalParserScenario(BaseParserScenario):
    def run(self, named_frames):
        named_frames["pl"] = pl
        return eval(self.expression, named_frames)


class SQLParserScenario(BaseParserScenario):
    def run(self, named_frames):
        return pl.SQLContext(**named_frames).execute(self.expression)


# Error messages generated upstream: We don't control wording.
MYSQL_INF = "inf can not be used with MySQL"
MYSQL_SYNTAX = "You have an error in your SQL syntax"

parser_scenarios = [
    SQLParserScenario(
        "nullable_comparison",
        "SELECT row_id FROM lf WHERE lhs = rhs ORDER BY row_id",
        {"row_id": [2]},
    ),
    SQLParserScenario(
        "nullable_comparison",
        "SELECT row_id FROM lf WHERE lhs IS DISTINCT FROM rhs ORDER BY row_id",
        {"row_id": [1, 3, 4, 6, 7]},
    ),
    SQLParserScenario(
        "nullable_comparison",
        "SELECT row_id FROM lf WHERE lhs IS NOT DISTINCT FROM rhs ORDER BY row_id",
        {"row_id": [2, 5]},
    ),
    SQLParserScenario(
        "nullable_comparison",
        "SELECT row_id FROM lf WHERE lhs <=> rhs ORDER BY row_id",
        {"row_id": [2, 5]},
    ),
    SQLParserScenario(
        "nullable_comparison",
        "SELECT lhs <=> rhs AS same, lhs IS DISTINCT FROM rhs AS different "
        "FROM lf ORDER BY row_id",
        {
            "same": [False, True, False, False, True, False, False],
            "different": [True, False, True, True, False, True, True],
        },
    ),
    SQLParserScenario(
        "sorting",
        "FROM lf",
        {},
        polars_errors={"polars==1.36.1": "this `SELECT` flavor is not supported"},
        alt_xfail={
            "polars==1.37.0": {"ints": [9, 9, 1, 1], "strs": ["Z", "A", "B", "C"]}
        },
    ),
    SQLParserScenario(
        "sorting",
        "SELECT DISTINCT ints FROM lf ORDER BY ints",
        {"ints": [1, 9]},
    ),
    SQLParserScenario(
        "sorting",
        "SELECT DISTINCT ON (ints) * FROM lf ORDER BY strs",
        {"ints": [9, 1], "strs": ["A", "B"]},
        alt_xfail={
            # DISTINCT rather than SORT is the top of the serialization,
            # and the sort seems to be repeated.
            # https://github.com/opendp/polars-to-ibis/issues/201
            "*": {"ints": [1, 9], "strs": ["B", "A"]}
        },
        backend_errors={
            "postgres": "function first(character varying) does not exist",
        },
    ),
    SQLParserScenario(
        "grouping",
        "SELECT keys, SUM(values) FROM lf GROUP BY keys ORDER BY values",
        {"keys": [0, 1], "values": [3, 7]},
    ),
    SQLParserScenario(
        "grouping",
        "SELECT keys, SUM(values) FROM lf GROUP BY ALL ORDER BY values",
        {"keys": [0, 1], "values": [3, 7]},
    ),
    SQLParserScenario(
        "grouping",
        "SELECT * FROM lf ORDER BY ALL OFFSET 1 LIMIT 2",
        {"keys": [0, 1], "values": [2, 3]},
    ),
    SQLParserScenario(
        "grouping",
        "SELECT * FROM lf ORDER BY ALL OFFSET 1 FETCH NEXT 2",
        # NOTE: "ROWS ONLY" seems to be optional
        # TODO; This doesn't seem correct.
        # Expecting the same results from "LIMIT 2" and "FETCH NEXT 2"
        # {"keys": [0, 1], "values": [2, 3]}
        # https://github.com/opendp/polars-to-ibis/issues/164
        {"keys": [0, 1, 1], "values": [2, 3, 4]},
    ),
    SQLParserScenario(
        "grouping",
        # Note: Adding a HAVING clause returns the correct results;
        # Without HAVING the results are wrong. (See above.)
        "SELECT keys, SUM(values) FROM lf GROUP BY keys HAVING keys = 0",
        {"keys": [0], "values": [3]},
    ),
    SQLParserScenario(
        "grouping",
        "SELECT keys, values, SUM(values) OVER key_window AS sum_values_by_key "
        "FROM lf WINDOW key_window AS (PARTITION BY keys)",
        {
            "keys": [0, 0, 1, 1],
            "values": [1, 2, 3, 4],
            "sum_values_by_key": [3, 3, 7, 7],
        },
        convert_errors={
            # TODO: Support "WINDOW" and "OVER"
            # https://github.com/opendp/polars-to-ibis/issues/162
            # TODO: Add "QUALIFY" when "OVER" works
            # https://github.com/opendp/polars-to-ibis/issues/163
            "*": "No value handler for 'Over'"
        },
    ),
    SQLParserScenario(
        "grouping",
        "SELECT values FROM lf WHERE values > ALL( keys )",
        {"values": [2, 3, 4]},
    ),
    SQLParserScenario(
        "sorting",
        "SELECT ints FROM lf WHERE strs > 'X'",
        {"ints": [9]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT 1 + ints / floats FROM lf",
        {"literal": [11.0, 11.0, 11.0, 11.0]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT 42 AS fortytwo FROM lf",
        {"fortytwo": [42, 42, 42, 42]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT CASE WHEN ints <= 3 THEN -1 END FROM lf",
        {"literal": [-1, -1, -1, None]},
        alt_xfail={
            # TODO: https://github.com/opendp/polars-to-ibis/issues/147
            "to_pandas": {"literal": [-1.0, -1.0, -1.0, nan]},
        },
    ),
    SQLParserScenario(
        "numeric",
        "SELECT CASE WHEN ints <= 1 THEN -1 ELSE 100 END FROM lf",
        {"literal": [-1, 100, 100, 100]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT CASE ints WHEN 1 THEN -1 END FROM lf",
        {"literal": [-1, None, None, None]},
        alt_xfail={
            # TODO: https://github.com/opendp/polars-to-ibis/issues/147
            "to_pandas": {"literal": [-1.0, nan, nan, nan]},
        },
    ),
    SQLParserScenario(
        "numeric",
        "SELECT CASE ints WHEN ints THEN -1 ELSE 100 END FROM lf",
        {"literal": [-1, -1, -1, -1]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT SUM(ints) AS sum_no_div FROM lf",
        {"sum_no_div": [10]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT SUM(ints) / 1 AS sum_div_1 FROM lf",
        {"sum_div_1": [10.0]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT SUM(ints) / CAST(COUNT(ints) AS FLOAT) AS mean_by_division FROM lf",
        {"mean_by_division": [2.5]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT CASE WHEN SUM(ints) > 1 THEN -1 ELSE 100 END FROM lf",
        {"literal": [-1]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT CASE WHEN ints > 1 THEN ints ELSE SUM(ints) END FROM lf",
        {"ints": [10, 2, 3, 4]},
    ),
    SQLParserScenario(
        "numeric",
        """
        SELECT CASE
        WHEN ints <= 1 THEN -1
        WHEN ints > 1 AND ints <= 3 then 0
        ELSE 1
        END FROM lf
        """,
        {"literal": [-1, 0, 0, 1]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT IIF(ints > 2, 'Big', 'Small') AS size FROM lf",
        {},
        polars_errors={"*": "unsupported function 'iif'"},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT ROUND(floats * 2) FROM lf",
        {"floats": [0, 0, 1, 1]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT SUM(ROUND(floats * 2)) FROM lf",
        {"floats": [2]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT SUM(floats) AS agg, ints AS not_agg FROM lf",
        {"agg": [1, 1, 1, 1], "not_agg": [1, 2, 3, 4]},
        # TODO: https://github.com/opendp/polars-to-ibis/issues/148
        convert_errors={"*": "Column 'floats' is not found in table."},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT ROUND(floats * PI(), 2) FROM lf",
        {"floats": [0.31, 0.63, 0.94, 1.26]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT ROUND(floats * PI(), ints) FROM lf",
        {},
        polars_errors={"*": "invalid value for ROUND decimals (ints)"},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select((pl.col.floats * 3.14159).round(2, 'half_away_from_zero'))",
        {"floats": [0.31, 0.63, 0.94, 1.26]},
        convert_errors={"*": "Unsupported round mode: HalfAwayFromZero"},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT PI() FROM lf LIMIT 1",
        {"literal": [math.pi]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT DEGREES(ints) FROM lf LIMIT 1",
        {"ints": [180 / math.pi]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT CHOOSE(ints, 2, 0, 2, 6) FROM lf",
        {},
        polars_errors={"*": "unsupported function 'choose'"},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT - ints AS negative FROM lf",
        {"negative": [-1, -2, -3, -4]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT '' AS empty, '\"' AS dquote FROM lf LIMIT 1",
        {"empty": [""], "dquote": ['"']},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT POWER(ints, 2) AS squares FROM lf",
        {"squares": [1.0, 4.0, 9.0, 16.0]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT POWER(2, ints) AS power_2 FROM lf",
        {"power_2": [2.0, 4.0, 8.0, 16.0]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT '日本' AS japan FROM lf limit 1",
        {"japan": ["日本"]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT LN(ints) FROM lf limit 1",
        {"ints": [math.log(1)]},
    ),
    SQLParserScenario(
        "numeric",
        "SELECT LOG2(ints) FROM lf limit 1",
        {"ints": [math.log(1)]},
    ),
    # TODO: Seemed to cause an unrelated test to fail?
    # https://github.com/opendp/polars-to-ibis/issues/151
    # EvalParserScenario(
    #     "numeric",
    #     "lf",
    #     {'floats': [0.1, 0.2, 0.3, 0.4], 'ints': [1, 2, 3, 4]},
    # ),
    EvalParserScenario(
        "numeric",
        "lf.select(pl.len())",
        {"len": [4]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(pl.len().cast(pl.Int64), pl.col.ints.sum())",
        {"len": [4], "ints": [10]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(pl.len().cast(pl.Int64).alias('n'), pl.col.ints.sum())",
        {"n": [4], "ints": [10]},
    ),
    SQLParserScenario(
        "weird_numbers",
        "SELECT * FROM lf",
        {"num": [0.0, None, inf, nan], "str": ["zero", "none", "inf", "nan"]},
        alt_xfail={
            "sqlite": {
                "num": [0.0, None, inf, None],
                "str": ["zero", "none", "inf", "nan"],
            },
            "to_pandas": {
                "num": [0.0, nan, inf, nan],
                "str": ["zero", "none", "inf", "nan"],
            },
        },
    ),
    EvalParserScenario(
        "nan_null_inf",
        "lf.select(pl.count('nan', 'null', 'inf'))",
        {"inf": [2], "nan": [2], "null": [1]},
        connection_errors={"mysql": MYSQL_INF},
        # TODO: sqlite treats nan as null and excludes from count
        # https://github.com/opendp/polars-to-ibis/issues/150
        alt_xfail={"sqlite": {"nan": [1], "null": [1], "inf": [2]}},
    ),
    EvalParserScenario(
        "nan_null_inf",
        "lf.select(pl.col.nan.count(), pl.col.null.count(), pl.col.inf.count())",
        {"nan": [2], "null": [1], "inf": [2]},
        connection_errors={"mysql": MYSQL_INF},
        # TODO: sqlite treats nan as null and excludes from count
        # https://github.com/opendp/polars-to-ibis/issues/150
        alt_xfail={"sqlite": {"nan": [1], "null": [1], "inf": [2]}},
    ),
    EvalParserScenario("numeric", "lf.sum()", {"floats": [1.0], "ints": [10]}),
    EvalParserScenario("numeric", "lf.select(pl.col.ints.sum())", {"ints": [10]}),
    EvalParserScenario(
        "numeric", "lf.select(pl.col.ints.sum().name.to_uppercase())", {"INTS": [10]}
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(pl.col.ints.sum().name.prefix('pre_'))",
        {"pre_ints": [10]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(pl.col.ints.sum().name.suffix('_post'))",
        {"ints_post": [10]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(div=pl.col.ints / 4, int_div=pl.col.ints // 4, mod=pl.col.ints % 4)",
        {"div": [0.25, 0.5, 0.75, 1.0], "int_div": [0, 0, 0, 1], "mod": [1, 2, 3, 0]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(pl.col.floats / 2)",
        {"floats": [0.05, 0.1, 0.15, 0.2]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(2 / pl.col.floats)",
        {"literal": [20.0, 10.0, 20.0 / 3, 5.0]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(pl.col.ints / pl.col.floats)",
        {"ints": [10.0, 10.0, 10.0, 10.0]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(pl.when(pl.col.ints > 3).then(pl.col.ints).otherwise(0))",
        {"ints": [0, 0, 0, 4]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(pl.col.ints.clip(0,1).sum())",
        {"ints": [4]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.mean()",
        {"floats": [0.25], "ints": [2.5]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.mean().cast(pl.Int16)",
        {"floats": [0], "ints": [2]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select((pl.col.ints + 2).cast(pl.Int16, strict=True))",
        {"ints": [3, 4, 5, 6]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select((pl.col.ints + 2).cast(pl.Int16, strict=False))",
        {"ints": [3, 4, 5, 6]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select((pl.col.ints + 2**17).cast(pl.Int16, strict=True))",
        {},
        polars_errors={"*": "conversion from `i64` to `i16` failed"},
    ),
    EvalParserScenario(
        # TODO: See handle_cast() and
        # https://github.com/opendp/polars-to-ibis/issues/182
        "numeric",
        "lf.select((pl.col.ints + 2**17).cast(pl.Int16, strict=False))",
        {"ints": [None, None, None, None]},
        backend_errors={
            "duckdb": "Type INT64 with value 131073 can't be cast",
            "postgres": "smallint out of range",
        },
        alt_xfail={"*": {"ints": [1, 2, 3, 4]}},
    ),
    EvalParserScenario(
        "numeric",
        "lf.median()",
        {"floats": [0.25], "ints": [2.5]},
        backend_errors={
            "sqlite": "Compilation rule for 'Median' operation is not defined",
            "mysql": "Compilation rule for 'Median' operation is not defined",
        },
    ),
    EvalParserScenario(
        "numeric",
        # This should return the same value as median, but it doesn't!
        "lf.quantile(0.5)",
        {"floats": [0.3], "ints": [3]},
        backend_errors={
            "sqlite": "Compilation rule for 'Quantile' operation is not defined",
            "mysql": "Compilation rule for 'Quantile' operation is not defined",
        },
        # BIG difference between the polars native version and the DB versions!
        tolerance=0.5,
    ),
    EvalParserScenario(
        "numeric",
        "lf.max()",
        {"floats": [0.4], "ints": [4]},
    ),
    EvalParserScenario("numeric", "lf.min()", {"floats": [0.1], "ints": [1]}),
    EvalParserScenario(
        "numeric",
        "lf.var()",
        {"floats": [5 / 3 / 100], "ints": [5 / 3]},
        tolerance=10e-6,
    ),
    EvalParserScenario(
        "numeric",
        "lf.std()",
        {"floats": [math.sqrt(5 / 3 / 100)], "ints": [math.sqrt(5 / 3)]},
        tolerance=10e-6,
    ),
    EvalParserScenario(
        "numeric",
        "lf.select("
        "    ints=pl.col('ints').clip(2.0,3.0),"
        "    floats=pl.col('floats').clip(2,3)"
        ")",
        {"floats": [2.0, 2.0, 2.0, 2.0], "ints": [2, 2, 3, 3]},
    ),
    EvalParserScenario(
        "sorting",
        "lf.sort(by='strs')",
        {
            "ints": [9, 1, 1, 9],
            "strs": ["A", "B", "C", "Z"],
        },
    ),
    EvalParserScenario(
        "sorting",
        "lf.sort(by=['ints', 'strs'])",
        {
            "ints": [1, 1, 9, 9],
            "strs": ["B", "C", "A", "Z"],
        },
    ),
    EvalParserScenario(
        "sorting",
        "lf.sort(by='strs', descending=True)",
        {
            "ints": [9, 1, 1, 9],
            "strs": ["Z", "C", "B", "A"],
        },
    ),
    EvalParserScenario(
        "sorting",
        "lf.sort(by=['ints', 'strs'], descending=True)",
        {
            "ints": [9, 9, 1, 1],
            "strs": ["Z", "A", "C", "B"],
        },
    ),
    EvalParserScenario(
        "sorting",
        "lf.sort(by=['ints', 'strs'], descending=[True, False])",
        {
            "ints": [9, 9, 1, 1],
            "strs": ["A", "Z", "B", "C"],
        },
    ),
    EvalParserScenario(
        "numeric",
        "lf.sort(by='ints').head(1)",
        {
            "ints": [1],
            "floats": [0.1],
        },
    ),
    EvalParserScenario(
        "select",
        "lf.select('ints')",
        {"ints": [1, 2, 3]},
        connection_errors={"mysql": MYSQL_SYNTAX},
    ),
    EvalParserScenario(
        "select",
        "lf.drop(['strs', 'bools', 'bytes'])",
        {"ints": [1, 2, 3]},
        connection_errors={"mysql": MYSQL_SYNTAX},
    ),
    EvalParserScenario(
        "select",
        "lf.select(new_name='ints')",
        {"new_name": [1, 2, 3]},
        connection_errors={"mysql": MYSQL_SYNTAX},
    ),
    EvalParserScenario(
        "select",
        "lf.select('ints', ten=10)",
        {"ints": [1, 2, 3], "ten": [10, 10, 10]},
        connection_errors={"mysql": MYSQL_SYNTAX},
    ),
    EvalParserScenario(
        "select",
        "lf.select('ints', ten=pl.lit('ten!'))",
        {"ints": [1, 2, 3], "ten": ["ten!", "ten!", "ten!"]},
        connection_errors={"mysql": MYSQL_SYNTAX},
    ),
    EvalParserScenario(
        "select",
        "lf.select('ints', ten=10.0)",
        {"ints": [1, 2, 3], "ten": [10.0, 10.0, 10.0]},
        connection_errors={"mysql": MYSQL_SYNTAX},
    ),
    EvalParserScenario(
        "select",
        "lf.select('ints', ten=pl.lit(10.0, pl.Float32))",
        {"ints": [1, 2, 3], "ten": [10.0, 10.0, 10.0]},
        connection_errors={"mysql": MYSQL_SYNTAX},
    ),
    EvalParserScenario(
        "select",
        "lf.select('ints', ten=False)",
        {"ints": [1, 2, 3], "ten": [False, False, False]},
        connection_errors={"mysql": MYSQL_SYNTAX},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(sum=pl.col('ints') + pl.col('floats'))",
        {"sum": [1.1, 2.2, 3.3, 4.4]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(diff=pl.col('ints') - pl.col('floats'))",
        {"diff": [0.9, 1.8, 2.7, 3.6]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(prod=pl.col('ints') * pl.col('floats'))",
        {"prod": [0.1, 0.4, 3 * 0.3, 1.6]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(div=pl.col('ints') / 2)",
        {"div": [0.5, 1.0, 1.5, 2.0]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(square=pl.col('ints') ** 2)",
        {"square": [1.0, 4.0, 9.0, 16.0]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(mod=pl.col('ints') % 2)",
        {"mod": [1, 0, 1, 0]},
    ),
    EvalParserScenario(
        "select",
        "lf.select(plus_ten=(-pl.col('ints')) + 10)",
        {"plus_ten": [9, 8, 7]},
        connection_errors={"mysql": MYSQL_SYNTAX},
    ),
    EvalParserScenario(
        "grouping",
        "lf.group_by('keys').agg(pl.col('values').sum()).sort(by='keys').select('values').head(1)",
        {"values": [3]},
    ),
    EvalParserScenario(
        "grouping",
        "lf.filter(pl.col('values') != 1)",
        {"keys": [0, 1, 1], "values": [2, 3, 4]},
    ),
    EvalParserScenario(
        "grouping",
        "lf.filter(pl.col('keys') != 1)",
        {"keys": [0, 0], "values": [1, 2]},
    ),
    EvalParserScenario(
        "grouping",
        "lf.filter(pl.col('values') != 1)",
        {"keys": [0, 1, 1], "values": [2, 3, 4]},
    ),
    EvalParserScenario(
        "grouping",
        "lf.filter(pl.col('values') > 2).select('values')",
        {"values": [3, 4]},
    ),
    EvalParserScenario(
        "grouping",
        "lf.filter(pl.col('values') >= 2).select('values')",
        {"values": [2, 3, 4]},
    ),
    EvalParserScenario(
        "grouping",
        "lf.filter(pl.col('values') < 2).select('values')",
        {"values": [1]},
    ),
    EvalParserScenario(
        "grouping",
        "lf.filter(pl.col('values') <= 2).select('values')",
        {"values": [1, 2]},
    ),
    EvalParserScenario(
        "hundred",
        "lf.filter((pl.col('ints') % 5 == 0) & (pl.col('ints') % 7 == 0))",
        {"ints": [0, 35, 70]},
    ),
    EvalParserScenario(
        "hundred",
        "lf.filter(~(pl.col('ints') > 1) | ~(pl.col('ints') < 99))",
        {"ints": [0, 1, 99, 100]},
    ),
    SQLParserScenario(
        "hundred",
        "SELECT ints FROM lf WHERE ints BETWEEN 40 AND 60 AND ints NOT BETWEEN 45 AND 55",
        {"ints": [40, 41, 42, 43, 44, 56, 57, 58, 59, 60]},
    ),
    SQLParserScenario(
        "hundred",
        "SELECT ints FROM lf WHERE ints IN (1, 2, 3)",
        {"ints": [1, 2, 3]},
        convert_errors={"*": "Unsupported Function"},
    ),
    SQLParserScenario(
        "hundred",
        "SELECT ints FROM lf WHERE ints = 1 OR ints == 2 OR NOT ints != 3 OR NOT ints <> 4",
        {"ints": [1, 2, 3, 4]},
    ),
    SQLParserScenario(
        "weird_numbers",
        "SELECT * FROM lf WHERE num IS NULL",
        {"str": ["none"], "num": [None]},
        alt_xfail={
            # The "nan ± ???" is here for downstream string-based assertions.
            "sqlite": {"num": [None, None], "str": ["none", "nan ± ???"]},
            "to_pandas": {"num": [nan, nan], "str": ["none", "nan ± ???"]},
            "duckdb+to_pandas": {"num": [nan], "str": ["none"]},
            "postgres+to_pandas": {"num": [nan], "str": ["none"]},
        },
    ),
    SQLParserScenario(
        "weird_booleans",
        "SELECT str, "
        "bool IS TRUE AS  true,   bool is NOT TRUE AS  not_true, "
        "bool IS FALSE AS false,  bool is NOT FALSE AS not_false, "
        "bool IS NULL AS  null,   bool is NOT NULL AS  not_null "
        "FROM lf",
        {
            "str": ["true", "false", "none"],
            "true": [True, False, None],
            "not_true": [False, True, None],
            "false": [False, True, None],
            "not_false": [True, False, None],
            "null": [False, False, True],
            "not_null": [True, True, False],
        },
        alt_xfail={
            "sqlite+to_pandas": {
                "str": ["true", "false", "none"],
                "true": [True, False, nan],
                "not_true": [False, True, nan],
                "false": [False, True, nan],
                "not_false": [True, False, nan],
                "null": [False, False, True],
                "not_null": [True, True, False],
            }
        },
    ),
    SQLParserScenario(
        "weird_booleans",
        "SELECT str, "
        "bool IS DISTINCT FROM TRUE AS  distinct_from_true,   bool is NOT DISTINCT FROM TRUE AS  not_distinct_from_true, "
        "bool IS DISTINCT FROM FALSE AS distinct_from_false,  bool is NOT DISTINCT FROM FALSE AS not_distinct_from_false, "
        "bool IS DISTINCT FROM NULL AS  distinct_from_null,   bool is NOT DISTINCT FROM NULL AS  not_distinct_from_null "
        "FROM lf",
        {
            "str": ["true", "false", "none"],
            "distinct_from_true": [False, True, True],
            "not_distinct_from_true": [True, False, False],
            "distinct_from_false": [True, False, True],
            "not_distinct_from_false": [False, True, False],
            "distinct_from_null": [True, True, False],
            "not_distinct_from_null": [False, False, True],
        },
    ),
    EvalParserScenario(
        "nan_null_inf",
        "lf.select('null').fill_null(111)",
        {"null": [0.0, 111.0]},
        connection_errors={"mysql": MYSQL_INF},
    ),
    EvalParserScenario(
        "nan_null_inf",
        "lf.select('nan').fill_nan(111)",
        {"nan": [0.0, 111.0]},
        connection_errors={"mysql": MYSQL_INF},
        alt_xfail={
            "sqlite+to_polars": {"nan": [0.0, None]},
            "sqlite+to_pandas": {"nan": [0.0, nan]},
            "sqlite+to_pyarrow": {"nan": [0.0, None]},
        },
    ),
    EvalParserScenario(
        "nan_null_inf",
        "lf.select(pl.col.null.fill_null(999))",
        {"null": [0.0, 999.0]},
        connection_errors={"mysql": MYSQL_INF},
    ),
    EvalParserScenario(
        "nan_null_inf",
        "lf.filter(pl.col('null') != 0)",
        {"inf": [], "nan": [], "null": []},
        connection_errors={"mysql": MYSQL_INF},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(floats=pl.col('floats').mean(), ints=pl.col('ints').mean())",
        {"floats": [0.25], "ints": [2.5]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select("
        "    floats=pl.col('floats').median(),"
        "    ints=pl.col('ints').median()"
        ")",
        {"floats": [0.25], "ints": [2.5]},
        backend_errors={
            "sqlite": "Compilation rule for 'Median' operation is not defined",
            "mysql": "Compilation rule for 'Median' operation is not defined",
        },
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(floats=pl.col('floats').sum(), ints=pl.col('ints').sum())",
        {"floats": [1.0], "ints": [10]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(floats=pl.col('floats').min(), ints=pl.col('ints').min())",
        {"floats": [0.1], "ints": [1]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(floats=pl.col('floats').max(), ints=pl.col('ints').max())",
        {"floats": [0.4], "ints": [4]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select((pl.col('floats') + pl.col('ints')).max())",
        {"floats": [4.4]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(floats=pl.col('floats').std(), ints=pl.col('ints').std())",
        {"floats": [math.sqrt(5 / 3 / 100)], "ints": [math.sqrt(5 / 3)]},
    ),
    EvalParserScenario(
        "numeric",
        "lf.select(floats=pl.col('floats').var(), ints=pl.col('ints').var())",
        {"floats": [5 / 3 / 100], "ints": [5 / 3]},
        alt_pass={
            # TODO: Confirm that this is an ok result for OpenDP,
            # since we care about small differences in floats!
            "postgres": {"floats": [0.016666666666666663], "ints": [5 / 3]}
        },
    ),
    EvalParserScenario(
        "numeric",
        "lf.select("
        "    floats=pl.col('floats').quantile(0.5),"
        "    ints=pl.col('ints').quantile(0.5)"
        ")",
        {"floats": [0.3], "ints": [3.0]},
        convert_errors={"polars==1.41.2": "Unsupported Function Quantile"},
        backend_errors={
            "sqlite": "Compilation rule for 'Quantile' operation is not defined",
            "mysql": "Compilation rule for 'Quantile' operation is not defined",
        },
        tolerance=0.5,
    ),
]
