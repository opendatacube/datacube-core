# This file is part of the Open Data Cube, see https://opendatacube.org for more information
#
# Copyright (c) 2015-2026 ODC Contributors
# SPDX-License-Identifier: Apache-2.0
"""
Build and index fields within documents.
"""

from __future__ import annotations

import math
from collections import namedtuple
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import Enum
from functools import cached_property
from threading import RLock
from typing import Any, TypeAlias, override

from sqlalchemy import and_, cast, func
from sqlalchemy.dialects import postgresql as postgres
from sqlalchemy.dialects.postgresql import INTERVAL, NUMRANGE, TSTZRANGE
from sqlalchemy.dialects.postgresql import Range as PgRange
from sqlalchemy.orm import aliased
from sqlalchemy.sql import ColumnElement, ColumnExpressionArgument, FromClause
from sqlalchemy.types import TIMESTAMP

from datacube import utils
from datacube.drivers.postgis._schema import Dataset, search_field_index_map
from datacube.model import Range
from datacube.model.fields import Expression, Field
from datacube.utils import get_doc_offset, parse_time
from datacube.utils.dates import tz_as_utc

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from datacube.model.fields import _AVAILABLE_TYPES
    from datacube.utils.changes import Offset

DatasetJoinArgs: TypeAlias = (
    tuple[FromClause] | tuple[FromClause, ColumnExpressionArgument]
)


class RangeBoundType(Enum):
    NORMAL_FIELD = 0
    UPPER_BOUND = 1
    LOWER_BOUND = 2

    def __bool__(self) -> bool:
        return self != self.NORMAL_FIELD


class _LockedCachedProperty[T](cached_property[T]):
    """A cached_property locked with an RLock. No lock after cache is populated."""

    _lock = RLock()

    @override
    def __get__(self, instance: Any, owner: type | None = None) -> T:  # type: ignore[override]
        with self._lock:
            return super().__get__(instance, owner)


class PgField(Field):
    """
    Postgis implementation of a searchable field. May be a value inside
    a JSONB column.
    """

    def __init__(
        self,
        name: str,
        description: str,
        alchemy_column: ColumnElement,
        indexed: bool,
        alchemy_table: FromClause | None = None,
        bound: RangeBoundType = RangeBoundType.NORMAL_FIELD,
        key: str | None = None,
    ) -> None:
        """
        Initialize a field definition backed by a SQLAlchemy expression.

        :param name: Field name
        :param description: Human-readable description of the field.
        :param alchemy_column: SQLAlchemy column or expression represented by the
            field.
        :param indexed: Indicates whether the field is indexed.
        :param alchemy_table: Optional SQLAlchemy table or selectable associated with
            the field.
        :param bound: Is this the upper/lower bound subfield of a range or a standalone
            field?  (Default: normal field)
        :param key: The search key used for this field in the search index. Defaults to
            the name of the field.
        """
        super().__init__(name, description)

        # The underlying SQLAlchemy column. (eg. DATASET.c.metadata)
        self.alchemy_column = alchemy_column
        self.indexed = indexed
        self.alchemy_table = alchemy_table
        self.bound = bound
        self.key = self.name if key is None else key

    @property
    def select_alchemy_table(self) -> FromClause:
        if self.alchemy_table is not None:
            return self.alchemy_table
        return self.alchemy_column.table

    def normalise_value(self, value):
        """
        Wrap the given value with any necessary type casts/conversions for this field.

        Overridden by other classes as needed.
        """
        # Default do nothing (eg. string datatypes)
        return value

    @_LockedCachedProperty
    def search_index_table(self) -> FromClause:
        if self.indexed or self.bound:
            search_table = search_field_index_map[self.type_name]
            return aliased(  # type: ignore[return-value]
                search_table, name=f"{search_table.__tablename__}-{self.name}"
            )
        return self.select_alchemy_table

    @_LockedCachedProperty
    def dataset_join_args(self) -> DatasetJoinArgs:
        if self.indexed or self.bound:
            return (
                self.search_index_table,
                and_(
                    Dataset.id == self.search_index_table.dataset_ref,  # type: ignore[attr-defined]
                    self.search_index_table.search_key == self.key,  # type: ignore[attr-defined]
                ),
            )
        return (self.search_index_table,)

    @property
    def alchemy_expression(self) -> ColumnExpressionArgument:
        """
        Get an SQLAlchemy expression for accessing this field.
        :return:
        """
        raise NotImplementedError("alchemy expression")

    @property
    def search_alchemy_expression(self) -> ColumnExpressionArgument:
        if self.bound:
            if self.bound == RangeBoundType.UPPER_BOUND:
                return func.upper(self.search_index_table.search_val)  # type: ignore[attr-defined]
            return func.lower(self.search_index_table.search_val)  # type: ignore[attr-defined]
        if self.indexed:
            return self.search_index_table.search_val  # type: ignore[attr-defined]
        return self.alchemy_expression

    @property
    def sql_expression(self) -> str:
        """
        Get the raw SQL expression for this field as a string.
        """
        return str(
            self.alchemy_expression.compile(  # type:ignore[union-attr]
                dialect=postgres.dialect(), compile_kwargs={"literal_binds": True}
            )
        )

    @override
    def __eq__(self, value) -> Expression:  # type: ignore[override]
        return EqualsExpression(self, value)

    @override
    def between(self, low, high) -> Expression:
        raise NotImplementedError("between expression")


class NativeField(PgField):
    """
    Fields hard-coded into the schema. (not user configurable)
    """

    def __init__(
        self,
        name: str,
        description: str,
        alchemy_column: ColumnElement,
        alchemy_expression: ColumnExpressionArgument | None = None,
        join_clause: ColumnExpressionArgument | None = None,
        # Should this be selected by default when selecting all fields?
        affects_row_selection: bool = False,
        **kwargs,
    ) -> None:
        super().__init__(name, description, alchemy_column, indexed=False, **kwargs)
        self._expression = alchemy_expression
        self.affects_row_selection = affects_row_selection
        self.join_clause = join_clause

    @property
    @override
    def alchemy_expression(self) -> ColumnExpressionArgument:
        expression = (
            self._expression if self._expression is not None else self.alchemy_column
        )
        return expression.label(self.name)  # type: ignore[union-attr]

    @override
    @_LockedCachedProperty
    def dataset_join_args(self) -> DatasetJoinArgs:
        if self.join_clause is None:
            return super().dataset_join_args
        return self.select_alchemy_table, self.join_clause


class PgDocField(PgField):
    """
    A field extracted from inside a (jsonb) document.
    """

    def value_to_alchemy(self, value):
        """
        Wrap the given value with any necessary type casts/conversions for this field.

        Overridden by other classes as needed.
        """
        # Default do nothing (eg. string datatypes)
        return value

    def search_value_to_alchemy(self, value):
        """
        Value to use in search tables. Identical to value_to_alchemy, unless it needs
        to be promoted to range type.
        """
        return self.value_to_alchemy(value)

    def parse_value(self, value):
        """
        Parse the value from a string. May be overridden by subclasses.
        """
        return value

    def _alchemy_offset_value(
        self,
        doc_offsets: Sequence[Offset],
        agg_function: Callable[[Any], ColumnElement],
        type_: type | None = None,
    ) -> ColumnElement:
        """
        Get an sqlalchemy value for the given offsets of this field's sqlalchemy column.
        If there are multiple they will be combined using the given aggregate function.

        Offsets can either be single:
            ('platform', 'code')
        Or multiple:
            (('platform', 'code'), ('satellite', 'name'))

        In the latter case, the multiple values are combined using the given aggregate function
        (defaults to using coalesce: grab the first non-null value)
        """
        if not doc_offsets:
            raise ValueError("Value requires at least one offset")

        if isinstance(doc_offsets[0], str):
            # It's a single offset.
            doc_offsets = [doc_offsets]

        alchemy_values = [
            self.value_to_alchemy(self.alchemy_column[offset].astext)
            for offset in doc_offsets
        ]
        if type_ is not None:
            alchemy_values = [cast(v, type_) for v in alchemy_values]
        # If there's multiple fields, we aggregate them (eg. "min()"). Otherwise use the one.
        return (
            agg_function(*alchemy_values)
            if len(alchemy_values) > 1
            else alchemy_values[0]
        )

    def _extract_offset_value(self, doc, doc_offsets, agg_function):
        """
        Extract a value for the given document offsets.

        Same as _alchemy_offset_value(), but returns the value instead of an sqlalchemy expression to calc the value.
        """
        if not doc_offsets:
            raise ValueError("Value requires at least one offset")

        if isinstance(doc_offsets[0], str):
            # It's a single offset.
            doc_offsets = [doc_offsets]

        values = (get_doc_offset(offset, doc) for offset in doc_offsets)
        values = [self.parse_value(v) for v in values if v is not None]

        if not values:
            return None
        if len(values) == 1:
            return values[0]
        return agg_function(*values)


class SimpleDocField(PgDocField):
    """
    A field with a single value (e.g. String, int) calculated as an offset inside
    a (jsonb) document.
    """

    def __init__(
        self,
        name: str,
        description: str,
        alchemy_column,
        indexed: bool,
        offset: Offset | Sequence[Offset] | None = None,
        selection: str = "first",
        **kwargs,
    ) -> None:
        super().__init__(name, description, alchemy_column, indexed, **kwargs)
        self.offset = offset
        if selection not in SELECTION_TYPES:
            raise ValueError(
                f"Unknown field selection type {selection}. Expected one of: {(SELECTION_TYPES,)!r}"
            )
        self.aggregation = SELECTION_TYPES[selection]

    @property
    @override
    def alchemy_expression(self):
        return self._alchemy_offset_value(self.offset, self.aggregation.pg_calc).label(
            self.name
        )

    @override
    def __eq__(self, value) -> Expression:  # type: ignore[override]
        return EqualsExpression(self, self.parse_value(value))

    @override
    def between(self, low, high) -> Expression:
        raise NotImplementedError("Simple field between expression")

    can_extract = True

    @override
    def extract(self, doc):
        return self._extract_offset_value(doc, self.offset, self.aggregation.calc)

    def evaluate(self, ctx):
        return self.extract(ctx)

    @override
    def parse_value(self, value) -> str:
        return str(value)


class UnindexableValue(Exception):  # noqa: N818
    pass


class NumericDocField(SimpleDocField):
    type_name: _AVAILABLE_TYPES = "numeric"

    @override
    def value_to_alchemy(self, value):
        return cast(value, postgres.NUMERIC)

    @override
    def search_value_to_alchemy(self, value):
        if isinstance(value, float) and math.isnan(value):
            raise UnindexableValue("Cannot index NaNs")
        alc_val = self.value_to_alchemy(value)
        return func.numrange(
            alc_val,
            alc_val,
            # Inclusive on both sides.
            "[]",
            type_=NUMRANGE,
        )

    @override
    def between(self, low, high) -> RangeBetweenExpression:
        # Numeric fields actually stored as ranges in current schema.
        # return ValueBetweenExpression(self, low, high)
        return RangeBetweenExpression(self, low, high, _range_class=PgRange)

    @override
    def parse_value(self, value) -> Decimal:  # type: ignore[override]
        return Decimal(value)


class IntDocField(NumericDocField):
    type_name: _AVAILABLE_TYPES = "integer"

    @override
    def parse_value(self, value) -> int:  # type: ignore[override]
        return int(value)


class DoubleDocField(NumericDocField):
    type_name: _AVAILABLE_TYPES = "double"

    @override
    def parse_value(self, value) -> float:  # type: ignore[override]
        return float(value)


class BoolDocField(SimpleDocField):
    type_name: _AVAILABLE_TYPES = "boolean"

    @override
    def search_value_to_alchemy(self, value):
        # Convert boolean to int (range) for indexing purposes
        return func.numrange(
            cast(int(value), postgres.NUMERIC),
            cast(int(value), postgres.NUMERIC),
            # Inclusive on both sides.
            "[]",
            type_=NUMRANGE,
        )

    @override
    def value_to_alchemy(self, value):
        return cast(value, postgres.BOOLEAN)

    @override
    def parse_value(self, value) -> bool:  # type: ignore[override]
        if isinstance(value, str):
            if value.lower() == "false":
                return False
            if value.lower() == "true":
                return True
        return bool(value)

    @override
    def __eq__(self, value) -> Expression:  # type: ignore[override]
        # For search field comparisons???
        return EqualsExpression(self, self.search_value_to_alchemy(value))


DateFieldLike: TypeAlias = datetime | date | str | ColumnElement


class DateDocField(SimpleDocField):
    type_name: _AVAILABLE_TYPES = "datetime"

    @property
    @override
    def alchemy_expression(self):
        return self._alchemy_offset_value(
            self.offset, self.aggregation.pg_calc, type_=TIMESTAMP(timezone=True)
        ).label(self.name)

    @override
    def value_to_alchemy(self, value: DateFieldLike) -> DateFieldLike:
        """
        Wrap a value as needed for this field type.
        """
        if isinstance(value, datetime | str):
            return self.normalise_value(value)
        if isinstance(value, ColumnElement):
            # SQLAlchemy expression or string are parsed in pg as dates.
            # NB: Do not cast here - casting here breaks expected behaviour in other timezones
            return value
        raise ValueError(f"Value not readable as date: {value!r}")

    @override
    def normalise_value(self, value: str | datetime) -> datetime:
        if isinstance(value, str):
            value = parse_time(value)
        return tz_as_utc(value)

    @override
    def search_value_to_alchemy(self, value):
        if isinstance(value, datetime):
            value = tz_as_utc(value)
        value = cast(value, TIMESTAMP(timezone=True))
        return func.tstzrange(
            value,
            value,
            # Inclusive on both sides.
            "[]",
            type_=TSTZRANGE,
        )

    @override
    def between(self, low, high) -> ValueBetweenExpression:
        return ValueBetweenExpression(
            self, self.value_to_alchemy(low), self.value_to_alchemy(high)
        )

    @override
    def parse_value(self, value: datetime | str) -> datetime:  # type: ignore[override]
        return utils.parse_time(value)

    @property
    def day(self) -> NativeField:
        """Get field truncated to the day"""
        return NativeField(
            f"{self.name}_day",
            f"Day of {self.description}",
            self.alchemy_column,
            alchemy_expression=cast(
                func.date_trunc("day", self.alchemy_expression),
                TIMESTAMP(timezone=True),
            ),
        )


class RangeDocField(PgDocField):
    """
    A range of values. Has min and max values, which may be calculated from multiple
    values in the document.
    """

    FIELD_CLASS = SimpleDocField

    def __init__(
        self,
        name: str,
        description: str,
        alchemy_column,
        indexed: bool,
        min_offset=None,
        max_offset=None,
        **kwargs,
    ) -> None:
        super().__init__(name, description, alchemy_column, indexed, **kwargs)
        self.lower = self.FIELD_CLASS(
            name + "_lower",
            description,
            alchemy_column,
            key=name,
            indexed=indexed,
            offset=min_offset,
            selection="least",
            bound=RangeBoundType.LOWER_BOUND,
        )
        self.upper = self.FIELD_CLASS(
            name + "_upper",
            description,
            alchemy_column,
            key=name,
            indexed=indexed,
            offset=max_offset,
            selection="greatest",
            bound=RangeBoundType.UPPER_BOUND,
        )

    @override
    def value_to_alchemy(self, value):
        raise NotImplementedError("range type")

    @property
    @override
    def alchemy_expression(self):
        return self.value_to_alchemy(
            (self.lower.alchemy_expression, self.upper.alchemy_expression)
        ).label(self.name)

    @override
    def __eq__(self, value) -> Expression:  # type: ignore[override]
        # Lower and higher are interchangeable here: they're the same type.
        casted_val = self.lower.value_to_alchemy(value)
        return RangeContainsExpression(self, casted_val)

    can_extract = True

    @override
    def extract(self, doc) -> Range | None:
        min_val = self.lower.extract(doc)
        max_val = self.upper.extract(doc)
        if not min_val and not max_val:
            return None
        return Range(min_val, max_val)


class NumericRangeDocField(RangeDocField):
    FIELD_CLASS = NumericDocField
    type_name: _AVAILABLE_TYPES = "numeric-range"

    @override
    def value_to_alchemy(self, value):
        low, high = value
        return func.numrange(
            cast(low, postgres.NUMERIC),
            cast(high, postgres.NUMERIC),
            # Inclusive on both sides.
            "[]",
            type_=NUMRANGE,
        )

    @override
    def search_value_to_alchemy(self, value):
        low, high = value
        if isinstance(low, float) and math.isnan(low):
            raise UnindexableValue("Cannot index NaNs")
        if isinstance(high, float) and math.isnan(high):
            raise UnindexableValue("Cannot index NaNs")
        return self.value_to_alchemy(value)

    @override
    def between(self, low, high) -> Expression:
        return RangeBetweenExpression(self, low, high, _range_class=PgRange)


class IntRangeDocField(NumericRangeDocField):
    FIELD_CLASS = IntDocField
    type_name: _AVAILABLE_TYPES = "integer-range"


class DoubleRangeDocField(NumericRangeDocField):
    FIELD_CLASS = DoubleDocField
    type_name: _AVAILABLE_TYPES = "double-range"


class DateRangeDocField(RangeDocField):
    FIELD_CLASS = DateDocField
    type_name: _AVAILABLE_TYPES = "datetime-range"

    @override
    def value_to_alchemy(self, value):
        low, high = value
        # Is OK to cast, because we are wrapping it in timezone-aware datatype.
        if isinstance(low, ColumnElement | str):
            low = cast(low, TIMESTAMP(timezone=True))
        if isinstance(high, ColumnElement | str):
            high = cast(high, TIMESTAMP(timezone=True))
        return func.tstzrange(
            low,
            high,
            # Inclusive on both sides.
            "[]",
            type_=TSTZRANGE,
        )

    @override
    def search_value_to_alchemy(self, value):
        low, high = value
        if isinstance(low, datetime):
            low = tz_as_utc(low)
        if isinstance(high, datetime):
            high = tz_as_utc(high)
        return func.tstzrange(
            low,
            high,
            # Inclusive on both sides.
            "[]",
            type_=TSTZRANGE,
        )

    @override
    def normalise_value(self, value):
        if isinstance(value, datetime):
            return tz_as_utc(value)
        if isinstance(value, PgRange):
            return PgRange(
                lower=tz_as_utc(value.lower),
                upper=tz_as_utc(value.upper),
                bounds=value.bounds,
            )
        return tuple(tz_as_utc(v) for v in value)

    @override
    def between(self, low, high) -> Expression:
        low = _number_implies_year(low)
        high = _number_implies_year(high)

        if isinstance(low, datetime) and isinstance(high, datetime):
            return RangeBetweenExpression(
                self,
                tz_as_utc(low).astimezone(UTC),
                tz_as_utc(high).astimezone(UTC),
                _range_class=PgRange,
            )
        raise ValueError(
            "Unknown comparison type for date range: "
            f"expecting datetimes, got: ({low!r}, {high!r})"
        )

    @property
    def expression_with_leniency(self):
        low = cast(self.lower.alchemy_expression, TIMESTAMP(timezone=True)) - cast(
            "500 milliseconds", INTERVAL
        )
        high = cast(self.upper.alchemy_expression, TIMESTAMP(timezone=True)) + cast(
            "500 milliseconds", INTERVAL
        )
        return func.tstzrange(
            low,
            high,
            # Inclusive on both sides.
            "[]",
            type_=TSTZRANGE,
        )


def _number_implies_year(v: int | float | datetime) -> datetime:
    """
    >>> _number_implies_year(1994)
    datetime.datetime(1994, 1, 1, 0, 0)
    >>> _number_implies_year(datetime(1994, 4, 4))
    datetime.datetime(1994, 4, 4, 0, 0)
    """
    if isinstance(v, int):
        return datetime(v, 1, 1)
    # The expression module parses all number ranges as floats.
    if isinstance(v, float):
        return datetime(int(v), 1, 1)

    return v


class PgExpression(Expression):
    def __init__(self, field: PgField) -> None:
        super().__init__()
        self.field = field

    @property
    def alchemy_expression(self):
        """
        Get an SQLAlchemy expression for accessing this field.
        """
        raise NotImplementedError("alchemy expression")


class ValueBetweenExpression(PgExpression):
    def __init__(self, field: PgField, low_value, high_value) -> None:
        super().__init__(field)
        self.low_value = low_value
        self.high_value = high_value

    @property
    @override
    def alchemy_expression(self):
        if self.low_value is not None and self.high_value is not None:
            return and_(
                self.field.search_alchemy_expression >= self.low_value,
                self.field.search_alchemy_expression <= self.high_value,
            )
        if self.low_value is not None:
            return self.field.search_alchemy_expression >= self.low_value
        if self.high_value is not None:
            return self.field.search_alchemy_expression <= self.high_value
        raise ValueError("Expect at least one of [low,high] to be set")


class RangeBetweenExpression(PgExpression):
    def __init__(self, field: PgField, low_value, high_value, _range_class) -> None:
        super().__init__(field)
        self.low_value = low_value
        self.high_value = high_value
        self._range_class = _range_class
        self._alc_val = self._range_class(self.low_value, self.high_value, bounds="[]")

    @property
    @override
    def alchemy_expression(self):
        return self.field.search_alchemy_expression.overlaps(self._alc_val)


class RangeContainsExpression(PgExpression):
    def __init__(self, field: PgField, value) -> None:
        super().__init__(field)
        self.value = value

    @property
    @override
    def alchemy_expression(self):
        return self.field.search_alchemy_expression.contains(self.value)


class EqualsExpression(PgExpression):
    def __init__(self, field: PgField, value) -> None:
        super().__init__(field)
        self.value = value

    @property
    @override
    def alchemy_expression(self):
        return self.field.search_alchemy_expression == self.value

    @override
    def evaluate(self, ctx) -> bool:
        return self.field.evaluate(ctx) == self.value  # type:ignore[attr-defined]


def parse_fields(doc: dict, table_column) -> dict[str, PgDocField]:
    """
    Parse a field spec document into objects.

    Example document:

    ::

        {
            # Field name:
            "lat": {
                # Field type & properties.
                "type": "float-range",
                "min_offset": [
                    # Offsets within a dataset document for this field.
                    ["extent", "coord", "ul", "lat"],
                    ["extent", "coord", "ll", "lat"],
                ],
                "max_offset": [
                    ["extent", "coord", "ur", "lat"],
                    ["extent", "coord", "lr", "lat"],
                ],
            }
        }

    :param table_column: SQLAlchemy jsonb column for the document we're reading fields from.
    """
    # Implementations of fields for this driver
    types = {
        SimpleDocField,
        IntDocField,
        BoolDocField,
        DoubleDocField,
        DateDocField,
        NumericRangeDocField,
        IntRangeDocField,
        DoubleRangeDocField,
        DateRangeDocField,
    }
    type_map = {f.type_name: f for f in types}
    # An alias for backwards compatibility
    type_map["float-range"] = NumericRangeDocField

    # No later field should have overridden string
    assert type_map["string"] == SimpleDocField

    def _get_fields(name: str, descriptor: dict, column) -> dict[str, PgDocField]:
        """
        :param column: SQLAlchemy table column
        """
        ctorargs = descriptor.copy()
        type_name = ctorargs.pop("type", "string")
        description = ctorargs.pop("description", None)
        indexed_val = ctorargs.pop("indexed", "true")
        indexed = (
            indexed_val.lower() == "true"
            if isinstance(indexed_val, str)
            else indexed_val
        )

        field_class = type_map.get(type_name)
        if not field_class:
            raise ValueError(
                f"Field {name!r} has unknown type {type_name!r}."
                f" Available types are: {list(type_map.keys())!r}"
            )
        try:
            fld = field_class(name, description, column, indexed, **ctorargs)
            if isinstance(fld, RangeDocField):
                return {
                    name: fld,
                    fld.lower.name: fld.lower,
                    fld.upper.name: fld.upper,
                }
            return {name: fld}
        except TypeError as e:
            raise RuntimeError(
                f"Field {name} has unexpected argument for a {type_name}", e
            ) from None

    fields: dict[str, PgDocField] = {}
    for name, descriptor in doc.items():
        fields.update(_get_fields(name, descriptor, table_column))
    return fields


def _coalesce(*values):
    """
    Return first non-none value.
    Return None if all values are None, or there are no values passed in.

    >>> _coalesce(1, 2)
    1
    >>> _coalesce(None, 2, 3)
    2
    >>> _coalesce(None, None, 3, None, 5)
    3
    """
    for v in values:
        if v is not None:
            return v
    return None


# How to choose/combine multiple doc values.
ValueAggregation = namedtuple("ValueAggregation", ("calc", "pg_calc"))
SELECTION_TYPES = {
    # First non-null
    "first": ValueAggregation(_coalesce, func.coalesce),
    # min/max
    "least": ValueAggregation(min, func.least),
    "greatest": ValueAggregation(max, func.greatest),
}
