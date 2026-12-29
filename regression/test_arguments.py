"""Checking the command line arguments. These tests don't need ZFS or root."""
from __future__ import annotations

import pytest

from zfs_autobackup.ZfsAutobackup import ZfsAutobackup


@pytest.mark.parametrize("arguments, expected_error", [
    ([], "Please specify BACKUP-NAME"),
    (["backup", "/target"], "Target should not start with a /"),
    (["backup", "--tag-seperator="], "Invalid tag seperator"),
    (["backup", "--tag-seperator=!"], "Invalid tag seperator"),
    (["backup", "--tag-seperator=_!"], "Invalid tag seperator"),
    (["backup", "--snapshot-format={}__%Y"], "Tag seperator '__' may not be used in snapshot format"),
    (["backup", "--tag=a__b"], "may not contain tag seperator"),
    (["backup", "--exclude-received"], "--exclude-received is no longer needed"),
])
def test_invalid_arguments(capsys: pytest.CaptureFixture, arguments: list[str], expected_error: str):
    """The program stops immediately, with a clear error and exit code 255."""
    with pytest.raises(SystemExit) as system_exit:
        ZfsAutobackup(arguments)
    assert system_exit.value.code == 255
    assert expected_error in capsys.readouterr().err


def test_invalid_schedule_is_a_general_error(capsys: pytest.CaptureFixture):
    """The schedule is parsed during the run, so run() returns the exit code."""
    assert ZfsAutobackup(["backup", "--keep-source=-1"]).run() == 255
    assert "Number of snapshots to keep cant be negative" in capsys.readouterr().err


@pytest.mark.parametrize("obsolete_option, expected_warning", [
    ("--resume", "The --resume option isn't needed anymore"),
    ("--raw", "The --raw option isn't needed anymore"),
    ("--ignore-replicated", "--ignore-replicated has been renamed, using --exclude-unchanged"),
])
def test_obsolete_options_still_work(capsys: pytest.CaptureFixture, obsolete_option: str, expected_warning: str):
    """They only give a warning, so that existing scripts and cron jobs don't break."""
    ZfsAutobackup(["backup", obsolete_option])
    assert expected_warning in capsys.readouterr().out


def test_ignore_replicated_is_exclude_unchanged():
    """The old option does the same as --exclude-unchanged=1."""
    assert ZfsAutobackup(["backup", "--ignore-replicated"]).args.exclude_unchanged == 1


@pytest.mark.parametrize("options, expected_levels", [
    ([], (False, False, False)),
    (["--destroy-changes"], (True, False, False)),
    (["--destroy-incompatible-snapshots"], (True, True, False)),
    (["--destroy-incompatible-datasets"], (True, True, True)),
])
def test_destroy_levels(options: list[str], expected_levels: tuple[bool, bool, bool]):
    """Every level includes the less dangerous levels, but never a more dangerous one."""
    args = ZfsAutobackup(["backup", *options]).args
    assert (args.destroy_changes, args.destroy_incompatible_snapshots,
            args.destroy_incompatible_datasets) == expected_levels
