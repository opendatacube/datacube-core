# This file is part of the Open Data Cube, see https://opendatacube.org for more information
#
# Copyright (c) 2015-2026 ODC Contributors
# SPDX-License-Identifier: Apache-2.0
"""
Tests for the CLI commands that read product and metadata type documents.
"""

import pytest
from click.testing import CliRunner

import datacube.scripts.cli_app
from datacube.utils import InvalidDocException

MEMORY_CONFIG = "default: {index_driver: memory}"

COMMANDS = [
    ("metadata", "add"),
    ("metadata", "update"),
    ("product", "add"),
    ("product", "update"),
]


def _run(*args: str):
    return CliRunner().invoke(
        datacube.scripts.cli_app.cli, ["--raw-config", MEMORY_CONFIG, *args]
    )


@pytest.mark.parametrize("command", COMMANDS)
def test_http_error_is_reported_without_backtrace(command, httpserver) -> None:
    httpserver.expect_request("/doc.yaml").respond_with_data(status=429)
    url = httpserver.url_for("/doc.yaml")

    result = _run(*command, url)

    # An uncaught exception would be stored here instead of SystemExit.
    assert isinstance(result.exception, SystemExit)
    assert result.exit_code == 1
    assert f"Failed to load {url}: HTTP Error 429: TOO MANY REQUESTS" in result.stderr


@pytest.mark.parametrize("command", COMMANDS)
def test_backtrace_is_available_when_very_verbose(command, tmp_path) -> None:
    missing = str(tmp_path / "missing.yaml")

    result = _run("-v", "-v", *command, missing)

    assert isinstance(result.exception, InvalidDocException)
    assert missing in str(result.exception)
