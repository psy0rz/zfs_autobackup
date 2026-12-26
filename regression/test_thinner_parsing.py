"""Parsing of thinner schedules. These tests don't need ZFS or root."""
import pytest

from zfs_autobackup.Thinner import Thinner


def test_spaces_around_rules_are_ignored():
    thinner = Thinner("5, 1d1w")
    assert thinner.always_keep == 5
    assert [str(rule) for rule in thinner.rules] == ["1d1w"]


def test_trailing_comma_is_ignored():
    thinner = Thinner("5,")
    assert thinner.always_keep == 5
    assert thinner.rules == []


def test_invalid_schedule_is_rejected():
    with pytest.raises(Exception):
        Thinner("XXX")


@pytest.mark.parametrize("schedule", ["1d1w 1w1m", "10,1d1w 1w1m,1m1y", "1d1w1w1m", "1d1w;1w1m", "1d1w1"])
def test_text_after_a_rule_is_rejected(schedule: str):
    with pytest.raises(Exception, match="Invalid schedule string"):
        Thinner(schedule)
