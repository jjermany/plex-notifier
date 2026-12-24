import logging
import sys

import pytest

from notifier_app.logging_utils import TZFormatter


def _format(message, *args, exc_info=None):
    record = logging.LogRecord("test", logging.ERROR, __file__, 1, message, args, exc_info)
    return TZFormatter("%(levelname)s | %(message)s").format(record)


@pytest.mark.parametrize(
    "url",
    [
        "/api/v2?apikey=fake-secret&cmd=get_users",
        "/api/v2?cmd=get_users&apikey=fake-secret",
        "/library/thumb/1?X-Plex-Token=fake-secret",
    ],
)
def test_credentials_in_urls_are_hidden(url):
    line = _format("Error: %s", f"Max retries exceeded with url: {url} (refused)")

    assert "fake-secret" not in line
    assert "(refused)" in line


def test_credentials_in_tracebacks_are_hidden():
    try:
        raise RuntimeError("url: /api/v2?apikey=fake-secret&cmd=get_users")
    except RuntimeError:
        line = _format("Failed", exc_info=sys.exc_info())

    assert "RuntimeError" in line
    assert "fake-secret" not in line


def test_ordinary_lines_are_unchanged():
    assert _format("Found %s episodes", 3) == "ERROR | Found 3 episodes"
