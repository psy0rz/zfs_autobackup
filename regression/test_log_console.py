"""Output to the console. These tests don't need ZFS or root."""
import pytest

from zfs_autobackup.LogConsole import LogConsole


def log_everything(log_console: LogConsole) -> None:
    log_console.verbose("verbose")
    log_console.debug("debug")
    log_console.warning("warning")
    log_console.error("error")


def test_without_color(capsys: pytest.CaptureFixture):
    """Every level has its own prefix, and only errors go to stderr."""
    log_everything(LogConsole(show_debug=True, show_verbose=True, color=False))
    assert capsys.readouterr() == ("  verbose\n# debug\n  NOTE: warning\n", "! error\n")


def test_with_color(capsys: pytest.CaptureFixture):
    """The same text, but every level has its own color. The color is reset at the end of every line."""
    pytest.importorskip("colorama")  # it's optional
    log_everything(LogConsole(show_debug=True, show_verbose=True, color=True))
    assert capsys.readouterr() == ("\x1b[22m  verbose\x1b[0m\n"
                                   "\x1b[32m# debug\x1b[0m\n"
                                   "\x1b[33m\x1b[22m  NOTE: warning\x1b[0m\n",
                                   "\x1b[31m\x1b[1m! error\x1b[0m\n")


def test_quiet(capsys: pytest.CaptureFixture):
    """Warnings and errors are always shown."""
    log_everything(LogConsole(show_debug=False, show_verbose=False, color=False))
    assert capsys.readouterr() == ("  NOTE: warning\n", "! error\n")


@pytest.mark.parametrize("color", [False, True])
def test_progress_is_replaced_by_the_next_line(capsys: pytest.CaptureFixture, color: bool):
    """Should also work without colorama."""
    clear_line = "\x1b[2K" if color else "\x1b[2K\r"
    if color:
        pytest.importorskip("colorama")

    log_console = LogConsole(show_debug=False, show_verbose=False, color=color)
    log_console.progress("working")
    log_console.progress("still working", current=1, total=3, failed=0)
    log_console.progress("still working", current=2, failed=1)
    log_console.clear_progress()

    assert capsys.readouterr().err == (">>> working\r" + clear_line +
                                       ">>> [1/3] still working\r" + clear_line +
                                       ">>> [2/3] still working (1 failed)\r" + clear_line)
