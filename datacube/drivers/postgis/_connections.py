# This file is part of the Open Data Cube, see https://opendatacube.org for more information
#
# Copyright (c) 2015-2026 ODC Contributors
# SPDX-License-Identifier: Apache-2.0

# We often have one-arg-per column, so these checks aren't so useful.
# pylint: disable=too-many-arguments,too-many-public-methods

# SQLAlchemy queries require "column == None", not "column is None" due to operator overloading:
# pylint: disable=singleton-comparison

"""
Postgis connection and setup
"""

from __future__ import annotations

import logging
import re
from contextlib import contextmanager
from typing import Any, override

from odc.geo import CRS
from sqlalchemy import create_engine, event

import datacube
from datacube.drivers.common_psql import catch_timeout
from datacube.index.exceptions import IndexSetupError, NoIndexError
from datacube.utils import json, jsonify_document

from ...cfg import psql_url_from_config
from . import _api, _core
from ._spatial import (
    crs_to_epsg,
    drop_spindex,
    ensure_spindex,
    spindex_for_crs,
    spindexes,
)

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable, Mapping

    from sqlalchemy import Connection
    from sqlalchemy.engine import Engine
    from sqlalchemy.engine.url import URL as EngineUrl  # noqa: N811

    from datacube.drivers.postgis._fields import PgField

    from ...cfg import ODCEnvironment
    from ._schema import SpatialIndex

_LIB_ID: str = "odc-" + str(datacube.__version__)

_LOG: logging.Logger = logging.getLogger(__name__)


class PostGisDb:
    """
    A thin database access api.

    It exists so that higher level modules are not tied to SQLAlchemy, connections or specifics of database-access.

    (and can be unit tested without any actual databases)

    Thread safe: the only shared state is the (thread-safe) sqlalchemy connection pool.

    But not multiprocess safe once the first connections are made! A connection must not be shared between multiple
    processes. You can call close() before forking if you know no other threads currently hold connections,
    or else use a separate instance of this class in each process.
    """

    driver_name = "postgis"  # Mostly to support parametrised tests

    def __init__(self, engine: Engine) -> None:
        # We don't recommend using this constructor directly as it may change.
        # Use static methods PostGisDb.create() or PostGisDb.from_config()
        self._engine = engine
        self._spindexes: Mapping[int, Any] | None = None

    @classmethod
    def from_config(
        cls,
        config_env: ODCEnvironment,
        application_name: str | None = None,
        validate_connection: bool = True,
    ) -> PostGisDb:
        app_name = cls._expand_app_name(application_name)

        return PostGisDb.create(
            config_env, application_name=app_name, validate=validate_connection
        )

    @classmethod
    def create(
        cls,
        config_env: ODCEnvironment,
        application_name: str | None = None,
        validate: bool = True,
    ) -> PostGisDb:
        url = psql_url_from_config(config_env)
        engine = cls._create_engine(
            url,
            application_name,
            config_env.db_iam_authentication,
            config_env.db_iam_timeout if config_env.db_iam_authentication else 600,
            config_env.db_connection_timeout,
            config_env.db_query_timeout,
        )
        if validate:
            if not _core.database_exists(engine):
                raise NoIndexError(
                    "\n\nNo DB schema exists. Have you run init?\n\t{init_command}".format(
                        init_command="datacube system init"
                    )
                )

            if not _core.schema_is_latest(engine, compatible=True):
                raise IndexSetupError(
                    "\n\nDB schema is out of date. "
                    "An administrator should run init:\n\t{init_command}".format(
                        init_command="datacube -v system init"
                    )
                )
        return PostGisDb(engine)

    @staticmethod
    def _create_engine(
        url: str | EngineUrl,
        application_name: str | None = None,
        iam_rds_auth: bool = False,
        iam_rds_timeout: float | int = 600,
        pool_timeout: int = 60,
        query_timeout: int = 0,
    ) -> Engine:
        connect_args: dict[str, Any] = {"application_name": application_name}
        if query_timeout:
            # Query timeout, in milliseconds.
            connect_args["options"] = f"-c statement_timeout={query_timeout}"
        if str(url).startswith("postgresql+psycopg://"):
            try:
                from psycopg import ClientCursor
            except ImportError:
                raise IndexSetupError(
                    "psycopg is required to work with the database. "
                    "Please install the psycopg package manually."
                ) from None
            connect_args["cursor_factory"] = ClientCursor
        try:
            engine = create_engine(
                url,
                echo=False,
                echo_pool=False,
                # 'AUTOCOMMIT' here means READ-COMMITTED isolation level with autocommit on.
                # When a transaction is needed we will do an explicit begin/commit.
                isolation_level="AUTOCOMMIT",
                json_serializer=_to_json,
                # If a connection is idle for this many seconds, SQLAlchemy will renew it rather
                # than assuming it's still open. Allows servers to close idle connections without clients
                # getting errors.
                pool_recycle=pool_timeout,
                connect_args=connect_args,
                plugins=["geoalchemy2"],
            )
        except ModuleNotFoundError:
            raise IndexSetupError(
                "psycopg2 is required to work with the database. "
                "Please install the [postgres] or [test] dependencies, "
                "or manually install psycopg2 or psycopg2-binary."
            ) from None

        if iam_rds_auth:
            from datacube.utils.aws import obtain_new_iam_auth_token

            handle_dynamic_token_authentication(
                engine, obtain_new_iam_auth_token, timeout=iam_rds_timeout, url=url
            )

        return engine

    @property
    def url(self) -> EngineUrl:
        return self._engine.url

    def close(self) -> None:
        """
        Close any idle connections in the pool.

        This is good practice if you are keeping this object in scope
        but won't be using it for a while.

        Connections should not be shared between processes, so this should be called
        before forking if the same instance will be used.

        (connections are normally closed automatically when this object is
         garbage collected)
        """
        self._engine.dispose()

    @classmethod
    def _expand_app_name(cls, application_name: str | None) -> str:
        """
        >>> PostGisDb._expand_app_name(None)  # doctest: +ELLIPSIS
        'odc-...'
        >>> PostGisDb._expand_app_name("")  # doctest: +ELLIPSIS
        'odc-...'
        >>> PostGisDb._expand_app_name("cli")  # doctest: +ELLIPSIS
        'cli odc-...'
        >>> PostGisDb._expand_app_name("a b.c/d")
        'a-b-c-d odc-...'
        >>> PostGisDb._expand_app_name(5)
        Traceback (most recent call last):
        ...
        TypeError: Application name must be a string
        """
        full_name = _LIB_ID
        if application_name:
            if not isinstance(application_name, str):
                raise TypeError("Application name must be a string")

            full_name = re.sub("[^0-9a-zA-Z]+", "-", application_name) + " " + full_name

        if len(full_name) > 64:
            _LOG.warning(
                "Application name is too long: Truncating to %s chars",
                (64 - len(_LIB_ID) - 1),
            )
        return full_name[-64:]

    @catch_timeout
    def init(self, with_permissions: bool = True) -> bool:
        """
        Init a new database (if not already set up).

        :return: If it was newly created.
        """
        is_new = _core.ensure_db(self._engine, with_permissions=with_permissions)
        if not is_new and not _core.schema_is_latest(self._engine):
            _core.update_schema(self._engine)

        return is_new

    def _refresh_spindexes(self) -> None:
        self._spindexes = spindexes(self._engine)

    @property
    def spindexes(self) -> Mapping[int, type[SpatialIndex]]:
        if self._spindexes is None:
            self._refresh_spindexes()
            assert self._spindexes is not None  # for type checker
        return self._spindexes

    def create_spatial_index(
        self, crs: CRS, with_permissions: bool
    ) -> type[SpatialIndex] | None:
        """
        Create a spatial index across the database, for the named CRS.

        :param crs:
        :param with_permissions: Whether to create db permissions.
        :return:
        """
        try:
            crs_id = crs_to_epsg(crs)
            spidx = self.spindexes.get(crs_id)
            if spidx is None:
                spidx = spindex_for_crs(crs)
                ensure_spindex(self._engine, spidx, crs_id, with_permissions)
                self._refresh_spindexes()
        except ValueError:
            _LOG.warning("Could not dynamically model an index for CRS %s", crs._str)
            return None
        return spidx

    def drop_spatial_index(self, crs: CRS) -> bool:
        """
        Create a spatial index across the database, for the named CRS.

        :param crs:
        :return:
        """
        crs_id = crs_to_epsg(crs)
        spidx = self.spindexes.get(crs_id)
        if spidx is None:
            return False
        result = drop_spindex(self._engine, spidx, crs_id)
        self._refresh_spindexes()
        return result

    def spatial_index(self, crs: CRS) -> type[SpatialIndex] | None:
        return self.spindexes.get(crs_to_epsg(crs))

    def spatially_indexed_crses(self, refresh: bool = False) -> Iterable[CRS]:
        if refresh:
            self._refresh_spindexes()
        return [CRS(epsg) for epsg in self.spindexes]

    @contextmanager
    def _connect(self) -> Generator[_api.PostgisDbAPI]:
        """
        Borrow a connection from the pool.

        The name connect() is misleading: it will not create a new connection if one is already available in the pool.

        Callers should minimise the amount of time they hold onto their connections. If they're doing anything between
        calls to the DB (such as opening files, or waiting on user input), it's better to return the connection
        to the pool beforehand.

        The connection can raise errors if not following this advice ("server closed the connection unexpectedly"),
        as some servers will aggressively close idle connections (e.g. DEA's NCI servers). It also prevents the
        connection from being reused while borrowed.

        Low level context manager, use <index_resource>._db_connection instead
        """
        with self._engine.connect().execution_options(
            isolation_level="AUTOCOMMIT", preserve_rowcount=True
        ) as connection:
            try:
                yield _api.PostgisDbAPI(self, connection)
            finally:
                connection.close()

    def _give_me_a_connection(self) -> Connection:
        # A Raw connection outside the pool, caller is responsible for closing.
        # (Used by transaction API)
        return self._engine.connect().execution_options(preserve_rowcount=True)

    @classmethod
    def get_dataset_fields(
        cls, metadata_type_definition: Mapping[str, Any]
    ) -> dict[str, PgField]:
        return _api.get_dataset_fields(metadata_type_definition)

    @override
    def __repr__(self) -> str:
        return f"PostgisDb<engine={self._engine!r}>"


def handle_dynamic_token_authentication(
    engine: Engine, new_token: Callable[..., str], timeout: float | int = 600, **kwargs
) -> None:
    last_token: list[str | None] = [None]
    last_token_time = [0.0]

    @event.listens_for(engine, "do_connect")
    def override_new_connection(dialect, conn_rec, cargs, cparams) -> None:
        # Handle IAM authentication
        # Importing here because the function `clock_gettime` is not available on Windows
        # which shouldn't be a problem, because boto3 auth is mostly used on AWS.
        from time import CLOCK_REALTIME, clock_gettime

        now = clock_gettime(CLOCK_REALTIME)
        if now - last_token_time[0] > timeout:
            last_token[0] = new_token(**kwargs)
            last_token_time[0] = now
        cparams["password"] = last_token[0]


def _to_json(o) -> str:
    # Postgres <=9.5 doesn't support NaN and Infinity
    fixedup = jsonify_document(o)
    return json.dumps(fixedup, default=_json_fallback)


def _json_fallback(obj: Any) -> None:
    """Fallback json serialiser."""
    raise TypeError(f"Type not serializable: {type(obj)}")
