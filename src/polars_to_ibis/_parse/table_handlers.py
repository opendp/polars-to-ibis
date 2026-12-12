"""
This is a private module: The API may change.
"""

import logging
from collections.abc import Callable
from typing import Any

import ibis  # pyright: ignore [reportMissingTypeStubs]
import ibis.expr.types as ir  # pyright: ignore [reportMissingTypeStubs]
from ibis import _ as defer  # pyright: ignore[reportMissingTypeStubs]

from polars_to_ibis._utils import abbreviate

from . import tags
from .utils import assert_no_extras, indent, outdent, split_tag_payload
from .value_handlers import (
    handle_binary_expr,
    handle_cast,
    handle_function,
    polars_expr_to_ibis_value,
)

logger = logging.getLogger(__name__)

PolarsPlan = dict[str, Any]
NamedValue = tuple[str, ir.Value]
ReturnsTable = Callable[..., ir.Table]
ReturnsValue = Callable[..., NamedValue]


# Main:


def update_polars_to_ibis(
    polars_plan: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    tag, payload = split_tag_payload(polars_plan)
    try:
        func = TABLE_REGISTRY[tag]
    except KeyError as e:  # pragma: no cover
        raise NotImplementedError(f"No table handler for {tag!r}") from e
    try:
        return func(payload, table=table, backend=backend)
    except NotImplementedError as e:
        raise NotImplementedError(f"{e}\nin {abbreviate(polars_plan)}")


# Registry:

TABLE_REGISTRY: dict[str, ReturnsTable] = {}


def table_handler(tag: str) -> Callable[..., ReturnsTable]:
    def deco(func: ReturnsTable) -> ReturnsTable:
        def wrapped_func(*args, **kwargs):
            if logger.isEnabledFor(logging.DEBUG):  # pragma: no cover
                # Just so we don't call abbreviate unless needed.
                logger.debug(
                    f"{indent()}--> polars table {tag}:\n{abbreviate(args[0])} "
                )
            to_return = func(*args, **kwargs)
            if logger.isEnabledFor(logging.DEBUG):  # pragma: no cover
                logger.debug(f"{outdent()}<-- ibis table:\n{to_return}")
            return func(*args, **kwargs)

        TABLE_REGISTRY[tag] = wrapped_func
        return func

    return deco


# Helpers:


def parse_sort_by_column(col_list: list[dict[str, str]]) -> list[str]:
    return [next(iter(col.values())) for col in col_list]


def infer_name(expr):
    match expr:  # pragma: no cover
        case tags.value.LEN:
            return "len"
        case {tags.value.LITERAL: _, **extras}:
            assert_no_extras(extras)
            return "literal"
        case {tags.value.COLUMN: name, **extras}:
            assert_no_extras(extras)
            return name
        case list():
            iter_over = range(len(expr))
        case dict():
            iter_over = expr.keys()
        case _:
            raise NotImplementedError(f"Can't infer column name from {expr!r}")

    for i_k in iter_over:  # pragma: no cover
        if name := infer_name(expr[i_k]):
            return name
    raise NotImplementedError(f"Can't infer column name from {expr!r}")


def is_aggregation(expr):
    tag, payload = split_tag_payload(expr)
    match tag:
        case tags.value.LEN | tags.value.AGG:
            return True
        case tags.value.CAST | tags.value.RENAME_ALIAS:
            return is_aggregation(payload["expr"])
        case tags.value.ALIAS:
            return is_aggregation(payload[0])
        case tags.value.BINARY_EXPR:
            return is_aggregation(payload["left"]) or is_aggregation(payload["right"])
        case tags.value.FUNCTION:
            return any(is_aggregation(child) for child in payload["input"])
        case tags.value.TERNARY:
            return any(
                is_aggregation(payload[key]) for key in ("predicate", "truthy", "falsy")
            )
        case _:
            return False


def apply_select_expr(col_list: list[dict[str, Any]], input_table):
    """
    Given col_list (the polars serialization for a select),
    and an ibis input_table
    apply the approriate ibis selects, aggregates, and drops to the input_table,
    and return the modified table.
    """
    select_kwargs: dict[str, ir.Value] = {}
    agg_kwargs: dict[str, ir.Value] = {}
    drop_args: list[str] = []
    for col in col_list:
        tag, payload = split_tag_payload(col)
        match (tag, payload):
            case (tags.value.LEN, None):
                agg_kwargs["len"] = input_table.count()
            case (tags.value.CAST, _):
                target_kwargs = agg_kwargs if is_aggregation(col) else select_kwargs
                target_kwargs[infer_name(payload)] = handle_cast(payload)
            case (tags.value.COLUMN, _):
                select_kwargs[payload] = payload
            case (tags.value.ALIAS, [expr, new_name]):
                target_kwargs = agg_kwargs if is_aggregation(col) else select_kwargs
                target_kwargs[new_name] = polars_expr_to_ibis_value(expr)
            case (
                tags.value.SELECTOR,
                {
                    "Difference": [
                        "Wildcard",
                        {
                            "ByName": {"names": names, "strict": True, **extras_1},
                            **extras_2,
                        },
                    ],
                    **extras_3,
                },
            ):
                assert_no_extras(extras_1, extras_2, extras_3)
                drop_args += names
            case (tags.value.FUNCTION, _):
                target_kwargs = agg_kwargs if is_aggregation(col) else select_kwargs
                target_kwargs[infer_name(col)] = handle_function(payload)
            case (tags.value.AGG, _):
                match payload:
                    case {
                        "Count": {
                            "input": {
                                "Selector": {
                                    "ByName": {
                                        "names": names,
                                        "strict": True,
                                        **extras_1,
                                    },
                                    **extras_2,
                                },
                                **extras_3,
                            },
                            "include_nulls": False,
                            **extras_4,
                        },
                        **extras_5,
                    }:
                        assert_no_extras(
                            extras_1, extras_2, extras_3, extras_4, extras_5
                        )
                        # Pull names from deep in the polars expr,
                        # and make each a high-level agg in ibis.
                        for name in names:  # pragma: no cover
                            agg_kwargs[name] = polars_expr_to_ibis_value(
                                {
                                    "Count": {
                                        "input": {"Column": name},
                                        "include_nulls": False,
                                    }
                                }
                            )
                    case _:
                        name = infer_name(payload)
                        agg_kwargs[name] = polars_expr_to_ibis_value(payload)
            case (tags.value.BINARY_EXPR, _):
                target_kwargs = agg_kwargs if is_aggregation(col) else select_kwargs
                target_kwargs[infer_name(col)] = handle_binary_expr(payload)
            case (
                tags.value.RENAME_ALIAS,
                {
                    "expr": expr,
                    "function": "ToUppercase",
                    **extras_1,
                },
            ):
                assert_no_extras(extras_1)
                column_name = infer_name(expr)
                agg_kwargs[column_name.upper()] = polars_expr_to_ibis_value(expr)
            case (
                tags.value.RENAME_ALIAS,
                {
                    "expr": expr,
                    "function": {"Suffix": suffix, **extras_1},
                    **extras_2,
                },
            ):
                assert_no_extras(extras_1, extras_2)
                column_name = infer_name(expr)
                agg_kwargs[column_name + suffix] = polars_expr_to_ibis_value(expr)
            case (
                tags.value.RENAME_ALIAS,
                {
                    "expr": expr,
                    "function": {"Prefix": prefix, **extras_1},
                    **extras_2,
                },
            ):
                assert_no_extras(extras_1, extras_2)
                column_name = infer_name(expr)
                agg_kwargs[prefix + column_name] = polars_expr_to_ibis_value(expr)
            case (
                tags.value.TERNARY,
                {
                    "predicate": predicate_expr,
                    "truthy": truthy_expr,
                    "falsy": falsy_expr,
                    **extras_1,
                },
            ):
                assert_no_extras(extras_1)
                ibis_value = polars_expr_to_ibis_value(predicate_expr).ifelse(
                    polars_expr_to_ibis_value(truthy_expr),
                    polars_expr_to_ibis_value(falsy_expr),
                )
                target_kwargs = (
                    agg_kwargs if is_aggregation(predicate_expr) else select_kwargs
                )
                target_kwargs[infer_name(truthy_expr)] = ibis_value
            case _:
                raise NotImplementedError(f"Unsupported select expr {tag}")

    if select_kwargs:
        input_table = input_table.select(**select_kwargs)
    if agg_kwargs:
        input_table = input_table.aggregate(**agg_kwargs)  # type: ignore
    if drop_args:
        input_table = input_table.drop(*drop_args)
    return input_table


# Table handlers:


@table_handler(tags.table.IR)
def handle_ir(
    payload: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    match payload:
        case {"dsl": dsl, "version": _version, **extras_1}:
            assert_no_extras(extras_1)
            return update_polars_to_ibis(dsl, table=table, backend=backend)
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.IR}")


@table_handler(tags.table.SCAN)
@table_handler(tags.table.DATA_FRAME_SCAN)
def handle_scan(
    payload: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    # Serialization changes between polars versions,
    # so only one of these will be covered in a given test run.
    match payload:  # pragma: no cover
        case {
            "df": _,
            "schema": {"fields": _, "metadata": None, **extras_1},
            **extras_2,
        }:
            assert_no_extras(extras_1, extras_2)
            return table
        case {
            "df": _,
            "schema": {"fields": _, **extras_1},
            **extras_2,
        }:
            assert_no_extras(extras_1, extras_2)
            return table
        case _:
            raise NotImplementedError(
                f"Unsupported {tags.table.SCAN} or {tags.table.DATA_FRAME_SCAN}"
            )


@table_handler(tags.table.SELECT)
def handle_select(
    payload: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    input_table = update_polars_to_ibis(payload["input"], table=table, backend=backend)

    match payload:
        case {
            "expr": expr,
            "options": {
                "duplicate_check": True,
                "run_parallel": True,
                "should_broadcast": True,
                **extras_1,
            },
            **extras_2,
        }:
            assert_no_extras(extras_1, extras_2)
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.SELECT}")

    input_table = apply_select_expr(expr, input_table)
    return input_table


@table_handler(tags.table.DISTINCT)
def handle_distinct(
    payload: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    match payload:
        case {
            "input": input_expr,
            "options": {
                "keep_strategy": keep_strategy,
                "maintain_order": True,
                "subset": subset,
                **extras_1,
            },
            **extras_2,
        }:
            assert_no_extras(extras_1, extras_2)
            if keep_strategy not in {"Any", "First"}:
                # Some Ibis backends do not support 'keep="last"'.
                raise NotImplementedError(f"Unsupported {keep_strategy=}")
            match subset:
                case None:
                    names = None
                case [
                    {
                        "Selector": {
                            "ByName": {
                                "names": names,
                                "strict": True,
                                **extras_1,
                            },
                            **extras_2,
                        },
                        **extras_3,
                    }
                ]:
                    assert_no_extras(extras_1, extras_2, extras_3)
                case _:
                    raise NotImplementedError(f"Unsupported {subset=}")
            input_table = update_polars_to_ibis(
                input_expr, table=table, backend=backend
            )
            return input_table.distinct(on=names, keep="first")
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.DISTINCT}")


@table_handler(tags.table.FILTER)
def handle_filter(
    payload: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    input_table = update_polars_to_ibis(payload["input"], table=table, backend=backend)
    match payload:
        case {"predicate": predicate, **extras}:
            assert_no_extras(extras)
            value = polars_expr_to_ibis_value(predicate)
            return input_table.filter(value)  # type: ignore
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.FILTER}")


@table_handler(tags.table.SLICE)
def handle_slice(
    payload: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    input_table = update_polars_to_ibis(payload["input"], table=table, backend=backend)
    match payload:
        case {"len": len, "offset": offset, **extras}:
            assert_no_extras(extras)
            if offset < 0:
                raise NotImplementedError(f"Unsupported offset: {offset}")
            return input_table.limit(len, offset=offset)
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.SLICE}")


@table_handler(tags.table.SORT)
def handle_sort(
    payload: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    input_table = update_polars_to_ibis(payload["input"], table=table, backend=backend)
    match payload:
        case {
            "by_column": by_column,
            "sort_options": {
                "descending": descending,
                "multithreaded": True,
                "limit": None,
                # The test suite covers both True or False for maintain_order,
                # and [True] and [False] for nulls_last.
                # but Ibis order_by() does not have any options.
                "maintain_order": _maintain_order,
                "nulls_last": _nulls_last,
                **extras_1,
            },
            "slice": None,
            "input": input_expr,
            **extras_2,
        }:
            assert_no_extras(extras_1, extras_2)
            undirected_sort_keys = parse_sort_by_column(by_column)
            directed_sort_keys = [
                ibis.desc(key) if desc else key
                for key, desc in zip(undirected_sort_keys, descending)
            ]
            return update_polars_to_ibis(
                input_expr,
                input_table,
                backend=backend,
            ).order_by(
                *directed_sort_keys  # type: ignore
            )
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.SORT}")


@table_handler(tags.table.H_STACK)
def handle_hstack(
    payload: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    match payload:
        case {
            "exprs": exprs,
            "input": input,
            "options": {
                "duplicate_check": True,
                "run_parallel": True,
                "should_broadcast": True,
                **extras_1,
            },
            **extras_2,
        }:
            pass
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.H_STACK} payload")

    updated_table = update_polars_to_ibis(input, table=table, backend=backend)
    for expr in exprs:
        match expr:
            case {tags.value.COLUMN: column, **extras}:
                assert_no_extras(extras)
                updated_table = updated_table.mutate(**{column: column})
            case {
                tags.value.CAST: {
                    "dtype": {tags.value.LITERAL: dtype_literal, **extras_1},
                    "expr": {tags.value.SELECTOR: "Wildcard", **extras_2},
                    # TODO: "NonStrict" can cause downstream errors in the DB,
                    # which we definitely don't want, particularly for OpenDP.
                    # https://github.com/opendp/polars-to-ibis/issues/182
                    "options": "Strict" | "NonStrict",
                    **extras_3,
                },
                **extras_4,
            }:
                assert_no_extras(extras_1, extras_2, extras_3, extras_4)
                all_columns = input[tags.table.MAP_FUNCTION]["input"][
                    tags.table.DATA_FRAME_SCAN
                ]["schema"]["fields"].keys()
                updated_table = updated_table.cast(  # type: ignore
                    {col: dtype_literal.lower() for col in all_columns}
                )
            case {tags.value.ALIAS: [expr, name], **extras_1}:
                assert_no_extras(extras_1)
                updated_table = updated_table.mutate(
                    **{name: polars_expr_to_ibis_value(expr)}
                )
            case {tags.value.LITERAL: expr, **extras_1}:
                assert_no_extras(extras_1)
                updated_table = updated_table.mutate(
                    literal=polars_expr_to_ibis_value({"Literal": expr})
                )
            case {
                tags.value.FUNCTION: {
                    "function": function,
                    "input": [
                        {
                            tags.value.SELECTOR: {
                                "Union": [
                                    {
                                        "ByDType": {
                                            "AnyOf": _,  # Numeric types
                                            **extras_1,
                                        },
                                        **extras_2,
                                    },
                                    {"ByDType": "Decimal", **extras_3},
                                ],
                                **extras_4,
                            },
                            **extras_5,
                        },
                        fill_expr,
                    ],
                    **extras_6,
                },
                **extras_7,
            }:
                assert_no_extras(
                    extras_1,
                    extras_2,
                    extras_3,
                    extras_4,
                    extras_5,
                    extras_6,
                    extras_7,
                )
                value = polars_expr_to_ibis_value(fill_expr)
                match function:
                    case "FillNull":
                        updated_table = updated_table.fill_null(value)  # type: ignore
                    case _:
                        raise NotImplementedError(
                            f"Unsupported {tags.table.H_STACK} function: {function}"
                        )
            case _:
                raise NotImplementedError(f"Unsupported {tags.table.H_STACK} expr")

    return updated_table


@table_handler(tags.table.GROUP_BY)
def handle_group_by(
    payload: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    input_table = update_polars_to_ibis(payload["input"], table=table, backend=backend)

    # Different serializations from different polars versions.
    # Not all branches will be covered.
    match payload:  # pragma: no cover
        case {
            "keys": keys,
            "aggs": [agg],
            "maintain_order": False,
            "options": {"dynamic": None, "rolling": None, "slice": None, **extras_1},
            "apply": None,
            "predicates": [],
            **extras_2,
        }:
            assert_no_extras(extras_1, extras_2)
        case {
            "keys": keys,
            "aggs": [agg],
            "maintain_order": False,
            "options": {"dynamic": None, "rolling": None, "slice": None, **extras_1},
            **extras_2,
        }:
            assert_no_extras(extras_1, extras_2)
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.GROUP_BY}")

    group_by_keys = parse_sort_by_column(keys)
    grouped_table = input_table.group_by(group_by_keys)

    match agg:
        case {tags.value.AGG: agg_payload, **extras_1}:
            assert_no_extras(extras_1)
            agg_payload_tag, agg_payload_payload = split_tag_payload(agg_payload)
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.GROUP_BY} agg")

    match agg_payload_payload:
        case {tags.value.COLUMN: column, **extras}:
            assert_no_extras(extras)
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.GROUP_BY} agg payload")

    match agg_payload_tag:
        case (
            tags.value.SUM
            | tags.value.MEAN
            | tags.value.MEDIAN
            | tags.value.MAX
            | tags.value.MIN
        ):
            return grouped_table.aggregate(  # type: ignore
                **{column: getattr(defer[column], agg_payload_tag.lower())()}
            )
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.GROUP_BY} agg stat")


@table_handler(tags.table.MAP_FUNCTION)
def handle_map_function(
    payload: PolarsPlan,
    table: ir.Table,
    backend: ibis.BaseBackend,
) -> ir.Table:
    input_table = update_polars_to_ibis(payload["input"], table=table, backend=backend)
    match payload:
        case {"function": {"Stats": stats, **extras_1}, **extras_2}:
            assert_no_extras(extras_1, extras_2)
        case {"function": {"FillNan": fill_nan_expr, **extras_1}, **extras_2}:
            assert_no_extras(extras_1, extras_2)
            float_columns = [
                name
                for name, dtype in input_table.schema().items()
                if dtype.is_floating()
            ]
            if not float_columns:
                return input_table
            if not backend.has_operation(ibis.expr.operations.IsNan):
                # SQLite stores NaN as NULL, so the original NaNs cannot be recovered.
                if backend.name == "sqlite":
                    return input_table
                raise NotImplementedError(f"{backend.name} does not support fill_nan")
            fill_nan_value = polars_expr_to_ibis_value(fill_nan_expr)
            return input_table.mutate(
                **{
                    col: input_table[col]
                    .isnan()  # type: ignore
                    .ifelse(fill_nan_value, input_table[col])
                    for col in float_columns
                }
            )
        case _:
            raise NotImplementedError(f"Unsupported {tags.table.MAP_FUNCTION}")

    match stats:
        case tags.value.MEAN:
            return table.aggregate(
                **{
                    col: getattr(getattr(input_table, col), stats.lower())().cast(
                        "float32"
                    )
                    for col in table.columns
                }
            )

        case tags.value.SUM | tags.value.MEDIAN | tags.value.MAX | tags.value.MIN:
            return table.aggregate(
                **{
                    col: getattr(getattr(input_table, col), stats.lower())()
                    for col in table.columns
                }
            )

        case {tags.value.VAR: {"ddof": 1, **extras_1}, **extras_2}:
            assert_no_extras(extras_1, extras_2)
            return table.aggregate(
                **{
                    col: getattr(input_table, col).var().cast("float32")
                    for col in table.columns
                }
            )

        case {tags.value.STD: {"ddof": 1, **extras_1}, **extras_2}:
            assert_no_extras(extras_1, extras_2)
            return table.aggregate(
                **{
                    col: getattr(input_table, col).std().cast("float32")
                    for col in table.columns
                }
            )

        case {
            tags.value.QUANTILE: {
                "quantile": {
                    tags.value.LITERAL: {
                        "Dyn": {"Float": quantile, **extras_1},
                        **extras_2,
                    },
                    **extras_3,
                },
                "method": "Nearest",
                **extras_4,
            },
            **extras_5,
        }:
            assert_no_extras(extras_1, extras_2, extras_3, extras_4, extras_5)
            return table.aggregate(
                **{
                    col: getattr(input_table, col).quantile(quantile)
                    for col in table.columns
                }
            )

        case _:
            raise ValueError(f"unsupported stats type: {stats}")
