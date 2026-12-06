"""Fixtures for the live read-only smoke suite (``tests/live/``).

Boots either the Standalone stack on ``:5112`` or the Docker Compose stack
on ``:5113`` with ``WEBUI_READ_ONLY=1`` and a locked-down config (empty
``ntfy_topic`` / ``heartbeat_url`` / ``heartbeat_fail_url``) so the
``alerting.monitor`` subprocess never contacts anything external.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from tests.qa.harness import (
    EPHEMERAL_PASSWORD,
    AuthSession,
    DemoStack,
    DockerStack,
    login_http,
    start_demo_stack,
    start_docker_demo,
)

# ``--target`` is registered once in tests/conftest.py and shared across the
# ui and live suites.


@pytest.fixture(scope="session")
def target(pytestconfig: pytest.Config) -> str:
    return pytestconfig.getoption("--target")


@pytest.fixture(scope="session")
def live_stack(target: str):
    """Spin up a read-only stack for the live smoke suite."""
    if target == "standalone":
        stack: DemoStack | DockerStack = start_demo_stack(
            extra_env={"WEBUI_READ_ONLY": "1"},
        )
    else:
        stack = start_docker_demo(read_only=True, start_alerting=False)
    try:
        yield stack
    finally:
        stack.stop()


@pytest.fixture(scope="session")
def live_password() -> str:
    return EPHEMERAL_PASSWORD


@pytest.fixture(scope="session")
def live_auth(live_stack, live_password) -> AuthSession:
    """One login per session — avoids the ``/login`` 10/min rate-limit bucket."""
    return login_http(live_stack.base_url, live_password)


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skip Docker-target tests gracefully when Docker is not available."""
    if config.getoption("--target") != "docker":
        return
    import shutil
    if shutil.which("docker") is None:
        skip = pytest.mark.skip(reason="Docker CLI not available for --target=docker")
        for item in items:
            item.add_marker(skip)
