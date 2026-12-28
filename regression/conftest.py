"""pytest loads this file automatically, because of its name. Nothing in here is called by our own code:

- Functions that start with pytest_ are hooks: pytest finds them by their name and calls them at a fixed moment.
- Fixtures are called for every test that has an argument with the same name.
"""
from __future__ import annotations

import subprocess
from typing import TYPE_CHECKING, Generator, Iterator

import pytest

from regression.zfs_test_environment import ZfsTestEnvironment, remove_stale_environments, why_zfs_is_unusable

if TYPE_CHECKING:
    import pluggy  # the plugin system of pytest


def pytest_report_header() -> str:
    """Hook, called once at the start: returns an extra line for the header of the output."""
    if why_zfs_is_unusable():
        return "ZFS: not usable, only the tests without the env fixture will work"
    version_command = subprocess.run(["zfs", "--version"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                     universal_newlines=True)
    if version_command.returncode != 0:
        return "ZFS: unknown version"  # OmniOS doesn't have this option
    return "ZFS: " + " ".join(version_command.stdout.split())


def pytest_sessionstart(session: pytest.Session) -> None:
    """Hook, called once before the first test: removes what a killed run left behind."""
    # with pytest-xdist this is also called in every worker, but only the main process should clean up
    is_xdist_worker = hasattr(session.config, "workerinput")
    if not is_xdist_worker and not why_zfs_is_unusable():
        remove_stale_environments()


@pytest.fixture
def env() -> Iterator[ZfsTestEnvironment]:
    """Fixture, called for every test that has an "env" argument: a source pool and a target pool, see
    ZfsTestEnvironment. The test runs during the yield, after that we clean up. (also if the test failed)"""

    # Fail instead of skip: otherwise nobody notices it if the CI can't run the tests anymore.
    unusable_reason = why_zfs_is_unusable()
    if unusable_reason:
        pytest.fail(unusable_reason, pytrace=False)

    environment = ZfsTestEnvironment()
    try:
        environment.setup()
        yield environment
    finally:
        environment.teardown()


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Function, call: pytest.CallInfo[None]
                              ) -> Generator[None, pluggy.Result[pytest.TestReport], None]:
    """Hook, called three times for every test (setup, call and teardown): adds the state of the pools to the report if
    the test failed.

    Because of hookwrapper=True this runs around the code of pytest that makes the report: pytest does that during the
    yield, and then sends the outcome back to us.
    """
    outcome = yield
    report = outcome.get_result()

    # "call" is the test itself. The pools still exist, because the teardown of the env fixture comes later.
    environment = item.funcargs.get("env")
    if report.when == "call" and report.failed and isinstance(environment, ZfsTestEnvironment):
        try:
            report.sections.append(("ZFS state after the failure", environment.describe()))
        except RuntimeError as describe_error:
            report.sections.append(("ZFS state after the failure", str(describe_error)))
