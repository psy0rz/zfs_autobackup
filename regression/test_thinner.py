"""The thinner itself, without snapshots. These tests don't need ZFS or root."""
from __future__ import annotations

import datetime
import random

import pytest

from zfs_autobackup.Thinner import Thinner
from zfs_autobackup.ThinnerRule import ThinnerRule


# ---- parsing of schedules


def test_spaces_around_rules_are_ignored():
    """People often type a space after a comma."""
    thinner = Thinner("5, 1d1w")
    assert thinner.always_keep == 5
    assert [str(rule) for rule in thinner.rules] == ["1d1w"]


def test_trailing_comma_is_ignored():
    """The empty text after the comma is not a rule, and not an error."""
    thinner = Thinner("5,")
    assert thinner.always_keep == 5
    assert thinner.rules == []


def test_negative_number_is_rejected():
    """The error should tell what is wrong, instead of only calling the schedule invalid."""
    with pytest.raises(Exception, match="^Number of snapshots to keep cant be negative"):
        Thinner("-1")


@pytest.mark.parametrize("rule, expected_error", [
    ("12X12m", "^Invalid period"),
    ("12d12X", "^Invalid ttl"),
    ("12d1d", "^Period cant be"),
    ("XXX", "^Invalid schedule"),
])
def test_invalid_rule_is_rejected(rule: str, expected_error: str):
    """The error is the same for a separate rule, and for a rule in a complete schedule."""
    with pytest.raises(Exception, match=expected_error):
        ThinnerRule(rule)
    with pytest.raises(Exception, match=expected_error):
        Thinner("10," + rule)


@pytest.mark.parametrize("schedule", ["1d1w 1w1m", "10,1d1w 1w1m,1m1y", "1d1w1w1m", "1d1w;1w1m", "1d1w1"])
def test_text_after_a_rule_is_rejected(schedule: str):
    """If this was ignored, a forgotten comma would silently disable the next rule."""
    with pytest.raises(Exception, match="Invalid schedule string"):
        Thinner(schedule)


# ---- thinning


class FakeSnapshot:
    def __init__(self, timestamp: int | None) -> None:
        self.timestamp = timestamp

    def __repr__(self) -> str:
        return "FakeSnapshot({})".format(self.timestamp)


@pytest.mark.parametrize("snapshot_count", [2, 3, 5])
def test_only_a_number_keeps_the_newest(snapshot_count: int):
    """Regardless of their age."""
    snapshots = [FakeSnapshot(timestamp) for timestamp in range(snapshot_count)]
    keeps, removes = Thinner("3").thin(snapshots, keep_objects=[], now=10 ** 9)
    assert keeps == snapshots[-3:]
    assert removes == snapshots[:-3]


@pytest.mark.parametrize("schedule", ["", "1d1w"])
def test_snapshots_without_timestamp_are_always_kept(schedule: str):
    """These are not ours."""
    old_snapshot = FakeSnapshot(100)
    other_snapshot = FakeSnapshot(None)
    keeps, removes = Thinner(schedule).thin([old_snapshot, other_snapshot], keep_objects=[], now=10 ** 9)
    assert keeps == [other_snapshot]
    assert removes == [old_snapshot]


def test_keep_objects_are_always_kept():
    """Also if the schedule keeps nothing."""
    snapshots = [FakeSnapshot(100), FakeSnapshot(200)]
    keeps, removes = Thinner("").thin(snapshots, keep_objects=[snapshots[0]], now=10 ** 9)
    assert keeps == snapshots[:1]
    assert removes == snapshots[1:]


def test_one_snapshot_per_period():
    """The oldest one of every period is kept, as long as it's not older than the ttl."""
    hour = 3600
    snapshots = [FakeSnapshot(hours * hour) for hours in range(0, 96, 6)]
    keeps, _ = Thinner("1d2d").thin(snapshots, keep_objects=[], now=90 * hour)
    assert [snapshot.timestamp // hour for snapshot in keeps] == [42, 48, 72]


# What's left of 7 years of random snapshots, with one per day on average. This is the result of the old regression
# tests, to notice it if the thinner ever changes its mind.
RANDOM_SNAPSHOTS_SCHEDULE = "5,10s1min,1d1w,1w1m,1m12m,1y5y"
RANDOM_SNAPSHOTS_RESULT = [
    "2023-01-03 10:53:16", "2024-01-02 15:43:29", "2025-01-01 06:15:32", "2026-01-01 02:48:23", "2026-04-07 20:07:36",
    "2026-05-07 02:30:29", "2026-06-06 01:19:46", "2026-07-06 06:38:09", "2026-08-05 05:08:53", "2026-09-04 03:33:04",
    "2026-10-04 05:27:09", "2026-11-04 04:01:17", "2026-12-03 13:49:56", "2027-01-01 17:02:00", "2027-01-03 04:26:42",
    "2027-02-01 14:16:02", "2027-02-12 03:31:02", "2027-02-18 00:33:10", "2027-02-26 21:09:54", "2027-03-02 08:05:18",
    "2027-03-03 16:46:09", "2027-03-04 06:39:14", "2027-03-06 03:35:41", "2027-03-08 12:24:42", "2027-03-08 20:34:57"]

# If everything is thinned at once, a few more are left: if the first snapshot of a period is too old, the next one in
# that period is kept. With incremental thinning that one was already destroyed long ago.
EXTRA_RESULT_WHEN_THINNED_AT_ONCE = ["2022-03-09 01:56:23", "2026-03-14 09:08:04", "2027-02-08 02:41:14"]


@pytest.mark.parametrize("thin_after_every_snapshot", [True, False], ids=["incremental", "at_once"])
def test_random_snapshots(thin_after_every_snapshot: bool):
    """Thin years of snapshots with a realistic schedule, and compare the result with the known result above."""
    thinner = Thinner(RANDOM_SNAPSHOTS_SCHEDULE)
    random_generator = random.Random(1337)
    now = 1589229252
    snapshots = []
    for _ in range(5000):
        now += int(random_generator.random() * (24 * 3600 + 1))
        if random_generator.random() >= 0.5:
            snapshots.append(FakeSnapshot(now))
        if thin_after_every_snapshot:
            snapshots, _ = thinner.thin(snapshots, keep_objects=[], now=now)
    snapshots, _ = thinner.thin(snapshots, keep_objects=[], now=now)

    expected_result = RANDOM_SNAPSHOTS_RESULT
    if not thin_after_every_snapshot:
        expected_result = sorted(RANDOM_SNAPSHOTS_RESULT + EXTRA_RESULT_WHEN_THINNED_AT_ONCE)
    assert [str(datetime.datetime.fromtimestamp(snapshot.timestamp, datetime.timezone.utc).replace(tzinfo=None))
            for snapshot in snapshots] == expected_result
