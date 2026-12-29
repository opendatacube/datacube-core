# This file is part of the Open Data Cube, see https://opendatacube.org for more information
#
# Copyright (c) 2015-2026 ODC Contributors
# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import importlib
import logging
from contextlib import contextmanager

import toolz
from deprecat import deprecat

from datacube.migration import ODC2DeprecationWarning

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

_LOG: logging.Logger = logging.getLogger(__name__)


@deprecat(
    reason="This function is deprecated and will be removed in 2.0. "
    "Please use importlib.import_module and getattr instead.",
    version="1.9.24",
    category=ODC2DeprecationWarning,
)
def import_function(func_ref: str) -> Callable:
    """
    Import a function available in the python path.

    Expects at least one '.' in the `func_ref`, eg::

        `module.function_name`
        `package.module.function_name`

    :param func_ref:
    :return: function
    """
    module_name, _, func_name = func_ref.rpartition(".")
    module = importlib.import_module(module_name)
    return getattr(module, func_name)


@contextmanager
def ignore_exceptions_if(
    ignore_errors, errors: tuple[type[Exception], ...] | None = None
):
    """Ignore Exceptions raised within this block if ignore_errors is True"""
    if errors is None:
        errors = (Exception,)

    if ignore_errors:
        try:
            yield
        except errors as e:
            _LOG.warning("Ignoring Exception: %s", e)
    else:
        yield


@deprecat(
    reason="This class has been deprecated. Please use cached_property from "
    "functools instead.",
    version="1.9.18",
    category=ODC2DeprecationWarning,
)
class cached_property:  # pylint: disable=invalid-name  # noqa: N801
    """
    A property that is only computed once per instance and then replaces
    itself with an ordinary attribute. Deleting the attribute resets the
    property.

    Source: https://github.com/bottlepy/bottle/commit/fa7733e075da0d790d809aa3d2f53071897e6f76
    """

    def __init__(self, func) -> None:
        self.__doc__ = func.__doc__
        self.func = func

    def __get__(self, obj, cls):
        if obj is None:
            return self
        value = obj.__dict__[self.func.__name__] = self.func(obj)
        return value


def sorted_items(
    d: Mapping | None, key: Callable | None = None, reverse: bool = False
) -> list:
    """Given a dictionary `d` return items: (k1, v1), (k2, v2)... sorted in
    ascending order according to key.

    :param d: dictionary
    :param key: optional function remapping key
    :param reverse: If True return in descending order instead of default ascending
    """
    if d is None:
        return []
    key = toolz.first if key is None else toolz.comp(key, toolz.first)
    return sorted(d.items(), key=key, reverse=reverse)
