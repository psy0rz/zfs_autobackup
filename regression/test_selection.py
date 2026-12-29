"""Which source datasets are selected, and where they end up on the target."""
from regression.zfs_test_environment import ZfsTestEnvironment


def test_selection(env: ZfsTestEnvironment):
    """All the values of the autobackup property, and how children inherit them."""
    env.source.create("data")
    env.source.create("data/child", autobackup=None)  # inherits it from data
    env.source.create("data/excluded", autobackup="false")
    env.source.create("only_children", autobackup="child")
    env.source.create("only_children/child", autobackup=None)
    env.source.create("only_parent", autobackup="parent")
    env.source.create("only_parent/child", autobackup=None)
    env.source.create("unselected", autobackup=None)

    env.backup(at=0)

    assert env.target.all_snapshots() == {"data": [0], "data/child": [0], "only_children/child": [0],
                                          "only_parent": [0]}


def test_change_selection_later(env: ZfsTestEnvironment):
    """Add a dataset to an existing backup, and after that remove another one."""
    env.source.create("data")
    env.source.create("later", autobackup=None)
    env.backup(at=0)
    assert env.target.all_snapshots() == {"data": [0]}

    env.source.set_autobackup("later", "true")
    env.backup("--allow-empty", at=1)
    assert env.target.all_snapshots() == {"data": [0, 1], "later": [1]}

    # the existing backup should stay
    env.source.set_autobackup("data", None)
    env.backup("--allow-empty", at=2)
    assert env.target.all_snapshots() == {"data": [0, 1], "later": [1, 2]}


def test_nothing_selected(env: ZfsTestEnvironment):
    """This is an error, otherwise the user would think that there is a backup."""
    env.source.create("unselected", autobackup=None)
    assert "No source filesystems selected" in env.backup(at=0, fails=True)


def test_invalid_property_value(env: ZfsTestEnvironment):
    """A typing error in the property should not silently exclude the dataset."""
    env.source.create("data", autobackup="yes")
    assert "illegal value: 'yes'" in env.backup(at=0, fails=True)


def test_property_format(env: ZfsTestEnvironment):
    """Only the custom property counts, so the normal autobackup property is ignored."""
    env.source.create("normal")
    env.source.create("custom", "-o", "custom_property:{}=true".format(env.backup_name), autobackup=None)

    env.backup("--property-format=custom_property:{}", at=0)

    assert env.target.all_snapshots() == {"custom": [0]}


def test_exclude_unchanged(env: ZfsTestEnvironment):
    """Datasets without changes since their latest snapshot are not selected, also if that snapshot is not ours."""
    env.source.create("changed")
    env.source.create("unchanged")
    env.source.snapshot("unchanged@other")

    env.backup("--allow-empty", "--exclude-unchanged=1", at=0)
    assert env.target.all_snapshots() == {"changed": [0]}

    # now everything is excluded, but that's not an error (issue #190)
    env.backup("--allow-empty", "--exclude-unchanged=1", at=1)
    assert env.target.all_snapshots() == {"changed": [0]}


def test_target_path_is_excluded(env: ZfsTestEnvironment):
    """If source and target are the same machine, a backup shouldn't back up itself. Other datasets that start with the
    same name should not be excluded. (issue #103)"""
    env.source.create("data")
    autobackup_property = "autobackup:{}=true".format(env.backup_name)
    target = env.create_target("backups", "-o", autobackup_property)
    other_dataset = env.create_target("backups_other", "-o", autobackup_property)

    env.backup(target=target, at=0)
    env.backup("--allow-empty", target=target, at=1)

    assert target.all_snapshots() == {"data": [0, 1], target.path + "/" + other_dataset.path: [0, 1]}


def test_backup_of_a_backup(env: ZfsTestEnvironment):
    """Send a backup to a second target, with the same backup name and the same snapshots."""
    env.source.create("data")
    first_target = env.create_target("first")
    env.backup(target=first_target, at=0)
    env.source.set_autobackup("data", None)

    # the autobackup property is never sent over, so the user has to do this
    env.shell("zfs set autobackup:{}=true {}".format(env.backup_name, first_target.name("data")))
    second_target = env.create_target("second")
    env.backup("--allow-empty", target=second_target, at=1)

    assert first_target.all_snapshots() == {"data": [0, 1]}
    assert second_target.all_snapshots() == {second_target.path + "/" + first_target.name("data"): [0, 1]}


def test_strip_path(env: ZfsTestEnvironment):
    """The name of the source pool is not a part of the target name."""
    env.source.create("data")
    env.backup("--strip-path=1", at=0)
    assert env.target.all_snapshots() == {env.target.path + "/data": [0]}


def test_strip_path_to_the_target_itself(env: ZfsTestEnvironment):
    """1:1 replication of a complete pool. The target pool already exists, so it has to be overwritten."""
    env.shell("zfs set autobackup:{}=true {}".format(env.backup_name, env.source.pool_name))
    env.source.create("data", autobackup=None)

    env.backup("--strip-path=1", "--destroy-incompatible-datasets", at=0)

    assert env.target.all_snapshots() == {env.target.path: [0], env.target.path + "/data": [0]}


def test_strip_path_collision(env: ZfsTestEnvironment):
    """Two source datasets would get the same target name, so nothing should be sent."""
    env.source.create("a/data")
    env.source.create("b/data")
    assert "Target collision" in env.backup("--strip-path=2", at=0, fails=True)
    assert env.target.datasets() == []


def test_strip_path_too_much(env: ZfsTestEnvironment):
    """The name of the source dataset has only two parts, so it's impossible to strip three."""
    env.source.create("data")
    assert "too much" in env.backup("--strip-path=3", at=0, fails=True)
