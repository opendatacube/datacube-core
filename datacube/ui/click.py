# This file is part of the Open Data Cube, see https://opendatacube.org for more information
#
# Copyright (c) 2015-2026 ODC Contributors
# SPDX-License-Identifier: Apache-2.0
"""
Common functions for click-based cli scripts.
"""

from __future__ import annotations

import copy
import functools
import logging
import os
import sys
from textwrap import dedent
from typing import Literal, override

import click
from lark.exceptions import UnexpectedCharacters, UnexpectedEOF
from sqlalchemy.exc import OperationalError, ProgrammingError

from datacube import __version__
from datacube.api.core import Datacube
from datacube.cfg import ConfigException, ODCConfig
from datacube.index import index_connect
from datacube.index.exceptions import IndexSetupError, NoIndexError
from datacube.ui.expression import parse_expressions
from datacube.utils import InvalidDocException, read_documents

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping, Sequence
    from pathlib import Path

    from click import Command
    from click.decorators import FC

    from datacube.cfg import ODCEnvironment
    from datacube.index import Index

_LOG_FORMAT_STRING = "%(asctime)s %(process)d %(name)s %(levelname)s %(message)s"
CLICK_SETTINGS: dict[str, list[str]] = {"help_option_names": ["-h", "--help"]}
_LOG: logging.Logger = logging.getLogger(__name__)


def _print_version(ctx, param, value) -> None:
    if not value or ctx.resilient_parsing:
        return

    click.echo(
        "{prog}, version {version}".format(
            prog="Open Data Cube core", version=__version__
        )
    )
    ctx.exit()


def compose(*functions):
    """
    >>> compose(lambda x: x + 1, lambda y: y + 2)(1)
    4
    """

    def compose2(f: Callable, g: Callable) -> Callable:
        return lambda x: f(g(x))

    return functools.reduce(compose2, functions, lambda x: x)


class ColorFormatter(logging.Formatter):
    colors: Mapping[str, Mapping[Literal["fg"], str]] = {
        "info": {"fg": "white"},
        "error": {"fg": "red"},
        "exception": {"fg": "red"},
        "critical": {"fg": "red"},
        "debug": {"fg": "blue"},
        "warning": {"fg": "yellow"},
    }

    @override
    def format(self, record):
        if not record.exc_info:
            record = copy.copy(record)
            record.levelname = click.style(
                record.levelname, **self.colors.get(record.levelname.lower(), {})
            )
        return logging.Formatter.format(self, record)


class ClickHandler(logging.Handler):
    @override
    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = self.format(record)
            click.echo(msg, err=True)
        except Exception:
            self.handleError(record)


def remove_handlers_of_type(logger, handler_type) -> None:
    for handler in logger.handlers:
        if isinstance(handler, handler_type):
            logger.removeHandler(handler)


def _init_logging(ctx, param, value) -> None:
    # When running in tests, we don't want to keep adding log handlers. It creates duplicate log messages up the wahoo.
    remove_handlers_of_type(logging.root, ClickHandler)
    handler = ClickHandler()
    handler.formatter = ColorFormatter(_LOG_FORMAT_STRING)
    logging.root.addHandler(handler)

    logging_level = logging.WARN - 10 * value
    logging.root.setLevel(logging_level)
    logging.getLogger("datacube").setLevel(logging_level)

    if logging_level <= logging.INFO:
        logging.getLogger("rasterio").setLevel(logging.INFO)
        logging.getLogger("alembic").setLevel(logging.WARNING)
    logging.getLogger("datacube").info(
        "Running datacube command: %s", " ".join(sys.argv)
    )

    if not ctx.obj:
        ctx.obj = {}

    ctx.obj["verbosity"] = value


def _add_logfile(ctx, param, value) -> None:
    formatter = logging.Formatter(_LOG_FORMAT_STRING)
    for logfile in value:
        handler = logging.FileHandler(logfile)
        handler.formatter = formatter
        logging.root.addHandler(handler)


def _log_queries(ctx, param, value) -> None:
    if value:
        logging.getLogger("sqlalchemy.engine").setLevel("INFO")


def _set_config(ctx, param, value: Sequence[str | Path]) -> Sequence[str | Path]:
    if value:
        if not any(os.path.exists(p) for p in value):
            raise ValueError(f"No specified config paths exist: {value}")

        if not ctx.obj:
            ctx.obj = {}
        paths = value
        ctx.obj["config_files"] = paths
    return value


def _set_environment(ctx, param, value) -> None:
    if not ctx.obj:
        ctx.obj = {}
    ctx.obj["config_environment"] = value


def _set_config_text(ctx, param, value) -> None:
    if not ctx.obj:
        ctx.obj = {}
    ctx.obj["config_text"] = value


#: pylint: disable=invalid-name
version_option = click.option(
    "--version",
    is_flag=True,
    callback=_print_version,
    expose_value=False,
    is_eager=True,
    help="Display the open data cube version number and exit.",
)
#: pylint: disable=invalid-name
verbose_option = click.option(
    "--verbose",
    "-v",
    count=True,
    callback=_init_logging,
    is_eager=True,
    expose_value=False,
    help="Use multiple times for more verbosity",
)
#: pylint: disable=invalid-name
logfile_option = click.option(
    "--log-file",
    multiple=True,
    callback=_add_logfile,
    is_eager=True,
    expose_value=False,
    help="Specify log file",
)
#: pylint: disable=invalid-name
config_option = click.option(
    "--config",
    "--config-file",
    "-C",
    multiple=True,
    default=[],
    callback=_set_config,
    expose_value=False,
    help="A path to a possible configuration path. Multiple can be provided, but only "
    "the first that can be read will be used.",
)

#: pylint: disable=invalid-name
raw_config_option = click.option(
    "--raw-config",
    "--config-text",
    "-R",
    default="",
    callback=_set_config_text,
    expose_value=False,
    help="Passing in the raw contents of the configuration file to use as a string. "
    "May be in JSON, YAML or INI format.  Cannot be used with the -C/--config option",
)
#: pylint: disable=invalid-name
environment_option = click.option(
    "--env",
    "-E",
    callback=_set_environment,
    expose_value=False,
    help="The ODC environment to use.  Defaults to 'default'.",
)
#: pylint: disable=invalid-name
log_queries_option = click.option(
    "--log-queries",
    is_flag=True,
    callback=_log_queries,
    expose_value=False,
    help="Print database queries.",
)

# This is a function, so it's valid to be lowercase.
#: pylint: disable=invalid-name
global_cli_options = compose(
    version_option,
    verbose_option,
    logfile_option,
    environment_option,
    config_option,
    raw_config_option,
    log_queries_option,
)


@click.group(
    name="datacube",
    help="Data Cube command-line interface",
    context_settings=CLICK_SETTINGS,
)
@global_cli_options
def cli() -> None:
    pass


def pass_config(f):
    """Get an ODCEnvironment object as the first argument."""

    def new_func(*args, **kwargs):
        obj = click.get_current_context().obj

        # Config options from context
        text = obj.get("config_text")
        paths = obj.get("config_files")
        specific_environment = obj.get("config_environment")

        if text and paths:
            raise click.ClickException(
                "Both config file paths AND explicit config text provided - choose one configuration approach"
            )

        try:
            cfg = ODCConfig(paths=paths, text=text)
            cfg_env = cfg[specific_environment]
        except ConfigException as e:
            raise click.ClickException(f"Configuration Error: {e}") from None

        _LOG.debug("Loaded datacube config: %r", cfg_env._name)
        return f(cfg_env, *args, **kwargs)

    return functools.update_wrapper(new_func, f)


def pass_index(app_name: str | None = None, expect_initialised: bool = True):
    """Get a connection to the index as the first argument.

    :param app_name:
        A short name of the application for logging purposes.
    :param expect_initialised:
        Whether to connect immediately on startup. Useful to catch connection config issues immediately,
        but if you're planning to fork before any usage (such as in the case of some web servers),
        you may not want this. For more information on thread/process usage, see datacube.index.Index
    """

    def decorate(f):
        @pass_config
        def with_index(config_env: ODCEnvironment, *args, **kwargs):
            command_path = click.get_current_context().command_path
            try:
                index = index_connect(
                    config_env,
                    application_name=app_name or command_path,
                    validate_connection=expect_initialised,
                )
                _LOG.debug("Connected to datacube index: %s", index)
            except (
                ConfigException,
                IndexSetupError,
                NoIndexError,
                OperationalError,
                ProgrammingError,
            ) as e:
                handle_exception("Error Connecting to database: %s", e)
                return None

            try:
                return f(index, *args, **kwargs)
            finally:
                index.close()
                del index

        return functools.update_wrapper(with_index, f)

    return decorate


def pass_datacube(app_name: str | None = None, expect_initialised: bool = True):
    """
    Get a DataCube from the current or default local settings.

    :param app_name:
        A short name of the application for logging purposes.
    :param expect_initialised:
        Whether to connect immediately on startup. Useful to catch connection config issues immediately,
        but if you're planning to fork before any usage (such as in the case of some web servers),
        you may not want this. For More information on thread/process usage, see datacube.index.Index
    """

    def decorate(f):
        @pass_index(app_name=app_name, expect_initialised=expect_initialised)
        def with_datacube(index: Index, *args, **kwargs):
            return f(Datacube(index=index), *args, **kwargs)

        return functools.update_wrapper(with_datacube, f)

    return decorate


def parse_endpoint(value) -> tuple[str, int]:
    ip, port = tuple(value.split(":"))
    return ip, int(port)


def handle_exception(msg: str, e: Exception) -> None:
    """
    Exit following an exception in a CLI app

    If verbosity (-v flag) is specified twice, dump out a stack trace.
    Otherwise, simply print the given error message.

    Include a '%s' in the message to print the single line message from the
    exception.

    :param e: caught Exception
    :param msg: Message to User with optional %s
    """
    ctx = click.get_current_context()
    if ctx.obj["verbosity"] >= 2:
        raise e
    if "%s" in msg:
        click.echo(msg % e, err=True)
    else:
        click.echo(msg, err=True)
    ctx.exit(1)


def parsed_search_expressions(f: FC):
    """
    Add [EXPRESSIONs] arguments to a click application

    Passes a parsed dict of search expressions to the `expressions` argument
    of the command.

    Also appends documentation on using search expressions to the command.

    WARNING: This wrapped expects an unlimited number of search expressions
    as click arguments, which means your command must take only click options
    or a specified number of arguments.
    """
    return _parse_search_exprs(f, is_option=False)


def parsed_query_expressions(f: FC):
    """
    Add the --query option to a click application

    Support search expressions as a click option rather than an argument"""
    return _parse_search_exprs(f, is_option=True)


def _parse_search_exprs(f: FC, is_option: bool):
    msg = dedent(f"""
    {"Query expressions" if is_option else "Provide [EXPRESSIONS]"} to filter datasets by searchable fields
    such as date, product name, spatial extents, maturity, or other properties using the following syntax:

    \b
        FIELD = VALUE
        FIELD in DATE-RANGE
        FIELD in [START, END]
        TIME < DATE
        TIME > DATE

    \b
    START and END can be either numbers or dates
    Dates follow YYYY, YYYY-MM, or YYYY-MM-DD format

    FIELD: x, y, lat, lon, time, product, ...

    \b
    eg. 'time in [1996-01-01, 1996-12-31]'
        'time in 1996'
        'time > 2020-01'
        'lon in [130, 140] lat in [-40, -30]'
        product=ls5_nbar_albers
        region="101010"

    """)

    def my_parse(ctx, param, value):
        try:
            return parse_expressions(*list(value))
        except (UnexpectedEOF, UnexpectedCharacters) as e:
            handle_exception(
                "Invalid expression. Please refer to command documentation.", e
            )

    if not is_option:
        if not f.__doc__:
            f.__doc__ = ""
        f.__doc__ += f"\n{msg}"
        return click.argument("expressions", callback=my_parse, nargs=-1)(f)
    msg += dedent("""
    \b
    For multiple expressions, provide the expressions as one string:
        e.g. --query 'product=ga_ls8c_ard_3 time in 2020'
    Alternatively, invoke the option once per expression:
        e.g. --query product=ga_ls8c_ard_3 --query 'time in 2020'
    """)
    return click.option(
        "--query", callback=my_parse, multiple=True, type=str, help=msg
    )(f)


def print_help_msg(command: Command) -> None:
    with click.Context(command) as ctx:
        click.echo(command.get_help(ctx))


def exit_on_empty_file(read_files_list: list) -> None:
    if len(read_files_list) == 0:
        click.echo("All files are empty, exit", err=True)
        sys.exit(1)


def read_documents_or_exit(files: Iterable[str]) -> list[tuple[str, dict]]:
    """
    Read all documents in the given files or URLs in a CLI app

    Exit with an error message if a file can't be read, or if all files are empty.
    """
    try:
        docs = list(read_documents(*files))
    except InvalidDocException as e:
        handle_exception("%s", e)
        return []
    exit_on_empty_file(docs)
    return docs
