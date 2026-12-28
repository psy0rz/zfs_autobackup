# AGENTS.md

Guidance for AI coding agents that work in this repository.

zfs-autobackup is a Python command line tool that makes ZFS snapshots, replicates them (local or over SSH) and thins
them out. It has no daemon and no config files. It selects datasets with a ZFS user property (`autobackup:NAME=true`)
and does all its work by running the normal `zfs` and `zpool` commands. People trust their backups to it, so
reliability and clear log output are more important than clever code.

The user manual is in the [GitHub wiki](https://github.com/psy0rz/zfs_autobackup/wiki), not in this repository.

## Commands

Run the tool from the source tree (`python -m zfs_autobackup` does nothing):

```sh
python -m zfs_autobackup.ZfsAutobackup --help
python -m zfs_autobackup.ZfsCheck --help
```

There is no linter or formatter configuration.

### Run the tests

The tests are in `regression/` and use pytest. Run them from the repository root. They run in parallel. All arguments go
to pytest:

```sh
sudo ./regression/run_tests                        # all tests, with coverage (CI uses this script)
sudo ./regression/run_tests -k test_incremental    # one test
sudo ./regression/run_tests -n 0                   # not parallel
./regression/run_tests_vm ubuntu -k test_incremental   # the same, in a virtual machine on this computer (also on macOS)
TEST_HOST=root@testmachine ./regression/run_tests_remote -k test_incremental    # the same, on your own test machine
python -m pytest regression/test_thinner.py        # without root and ZFS
```

- The tests use **real ZFS** on sparse files in `/tmp`. They need root, ZFS, SSH access to localhost, `mbuffer` and the
  compression programs from `compressors.py`.
- These files do not need root and ZFS: `test_arguments.py`, `test_cmd_pipe.py`, `test_hashers.py`,
  `test_log_console.py` and `test_thinner.py`.
- Each test has its own pools and its own directory, `/tmp/zfs_autobackup_test_<id>/`. You can start more than one run at
  the same time.
- If a run is killed, the next run removes the pools that stayed behind.
- The `prepare_*` scripts can add a key to `/root/.ssh/authorized_keys`. They do not change `~/.ssh/config`.
- `run_tests_remote` copies the working tree to `/root/zfs-autobackup` on `TEST_HOST` with `rsync --delete`. Then it runs
  `run_tests` there. You do not have to commit first. There is no default host. You need SSH access as root to that host.
- `rsync --delete` removes files that exist only on the remote side. Do not keep work there.
- Use `run_tests_vm ubuntu` as the standard way to test. Use another system only if the change needs it.
- `run_tests_vm` does everything for a test in a virtual machine: it starts the machine (`start_anyvm`), prepares it
  (`prepare_<os>`, only if necessary) and runs the tests (`run_tests_remote`). It supports `alpine`, `debian`, `ubuntu`,
  `freebsd` and `omnios`. It needs [anyvm](https://github.com/anyvm-org/anyvm).
- The virtual machine keeps running. Its SSH name is `<os>-zfs-test`, and its files are in `./vms`.
- The `prepare_<os>` scripts install everything that the tests need. You can also run them on your own test machine,
  together with `prepare_ssh`. CI uses them too.
- Reboot the machine after `prepare_alpine`, because it can upgrade the kernel. `run_tests_vm` and the CI do this for you.
- OmniOS has no package for `lzop`. FreeBSD and OmniOS do not get `xxhash`. The tests for these are skipped there.
- If you cannot run the tests, say so. Do not replace ZFS with mocks to make them run.

## Architecture

### Program flow

`CliBase` (common options, logging, `VERSION`) → `ZfsAuto` (backup name, SSH, name formats, selection) →
`ZfsAutobackup`. `ZfsCheck` inherits directly from `CliBase` and works only locally.

`ZfsAutobackup.run()` is the place to start reading:

1. Create the source `ZfsNode` and select datasets by property.
2. `ZfsNode.consistent_snapshot()` makes all snapshots of one pool in one atomic `zfs snapshot` command.
3. Without a target path: thin the source and stop (snapshot-only mode).
4. With a target path: `sync_datasets()` loops over the datasets and calls `sync_snapshots()` for each one. After that
   it handles target datasets that are missing on the source.

An error in one dataset does not stop the others. It adds to the fail count, which becomes the exit code. With `--debug`
the first error stops the run. Exit code 255 is a general error.

### ZFS object model

- `ZfsDataset` is the base class. `ZfsContainer` is a filesystem or volume. `ZfsSnapshot` and `ZfsBookmark` share
  `ZfsPointInTime`. There is an overview at the top of `ZfsDataset.py`.
- `ZfsNode` is one side of the transfer (source or target). It inherits from `ExecuteNode`, which runs commands locally
  or through SSH.
- Get objects through the node (`get_container()`, `get_snapshot()`, `get_bookmark()`). Do not construct them. The node
  keeps one cached object per name, and ignores `force_exists` if the object already exists.
- Objects are equal if their names are equal. The node is not compared, so a source and a target dataset with the same
  name are "equal".

### Running commands and `--test` mode

All commands go through `ExecuteNode.run()`, as a list of arguments. It does the quoting, SSH and logging. Use
`ExecuteNode.PIPE` for a shell pipe. `pipe=True` returns a `CmdPipe` that you can give to another `run()` as `inp`, also
on a different node. This is how `zfs send` connects to `zfs recv`.

If SSH fails (exit code 255 on a remote node), `run()` raises `SshError`. Do not handle this as a normal result of the
command: we do not know if the command was executed. The sending side of a pipe gives a normal `ExecuteError`, because its
SSH also returns 255 if the receiving side stops early.

The `readonly` argument controls `--test`:

- Set `readonly=True` for a command that changes nothing. Otherwise `--test` skips it and you get empty output.
- **Never set `readonly=True` for a command that makes changes.** `--test` would then really execute it.
- A pipe runs in `--test` mode only if all its commands are readonly.

`--test` simulates the complete run, so later steps must see the result of skipped commands. Code that creates or
destroys something must also update the cached state: `force_exists`, the snapshot cache, and `simulate_properties()`.
A simulated object has an empty `guid`, and `guid_matches()` accepts that.

If ZFS would refuse something and we can know that before, `--test` must show the error too. For example,
`simulate_destroy_errors()` finds clones and holds that block a `zfs destroy`.

### Snapshot sync (`sync_snapshots.py`)

`_plan_sync()` decides everything before the transfer starts:

- It finds the latest common snapshot. It prefers a source bookmark, then a snapshot with the same name, then any match
  by GUID.
- It gives the thinner our existing target snapshots **plus the ones that could be sent**. Snapshots that the thinner
  would remove are never sent. The thinner never sees snapshots that are not ours, because they would count for the
  "keep last N" of the schedule.
- For a clone without a common snapshot, the origin snapshot becomes the incremental base. `sync_datasets()` sorts the
  datasets so that origins go before their clones.

Then `sync_snapshots()` destroys obsolete snapshots (also with `--no-send`), checks the resume token, handles
incompatible target snapshots, and transfers the snapshots one by one, with cleanup after each transfer.

The common snapshot must survive on both sides, or the next incremental send is not possible. On the source, a bookmark
protects this position. If bookmarks are off, not supported by both pools, or refused by ZFS (for example no permission),
a hold on the source snapshot is used. On the target, a hold is used.

### Names

A snapshot is "ours" (`is_ours`) if its name matches the snapshot format, by default `NAME-%Y%m%d%H%M%S`. Its age comes
from the name, not from ZFS. The thinner only removes our snapshots.

A name can have a tag after the separator `__`. On our bookmarks the tag is the GUID of the target path, so that
multiple targets do not use each other's bookmarks. Compare names with `tagless_suffix`, not `suffix`, when the tag must
not matter.

## Conventions

- Get the current time only from `util.datetime_now()`. The tests mock it.
- Support Linux, FreeBSD and SmartOS, and different ZFS versions. Detect support for an option
  (`supported_send_options`, pool `features`) instead of assuming it.
- Support Python 3.7 and later (see `python_requires` in `setup.py`).
- Annotate all arguments and return values, also `-> None`. (`test_...()` functions do not need a return type.) Do not
  put types in docstrings or comments. Describe an argument with `:param name:` in the docstring, if its name is not
  clear enough.
- Start each file with `from __future__ import annotations` and use the new syntax in annotations: `list[str]`,
  `str | None`. Quotes are not necessary there. Other code really runs, so on Python 3.7 it needs quotes
  (`cast("list[str]", ...)`) or the names from `typing` (`CommandPart = Union[str, int]`).
- If an import is only necessary for a type and would be circular, put it below `if TYPE_CHECKING:`.
- Do not add runtime dependencies. `colorama` is optional at runtime. `xxhash` is only necessary for
  `zfs-check --hash=xxh64`, and the user installs it.
- Each extra `zfs` command per dataset or snapshot is slow over SSH. `test_scaling.py` counts the commands and fails if
  the number changes too much. Use the cached properties and lists.

### Language

Write English in ASD-STE100 (Simplified Technical English) where possible: short sentences, active voice, simple words,
and one meaning for each word. This applies to documentation, code comments, docstrings, commit messages, and messages
and help texts of the program.

Exceptions:

- Code, commands, option names, ZFS terms and quoted output stay as they are.
- Introductions and overviews for people can have a more natural style.
- Do not rewrite existing text only to change its style.

## Writing tests

Tests go in `regression/`. The `env` fixture gives an empty source pool and an empty target pool:

```python
from regression.zfs_test_environment import ZfsTestEnvironment


def test_incremental(env: ZfsTestEnvironment):
    env.source.create("data")
    env.backup(at=0)
    env.backup("--allow-empty", at=1)
    assert env.target.snapshots("data") == [0, 1]
```

- Make only the datasets that the test needs. Usually that is one dataset.
- `create()` and `clone()` of `env.source` also set the `autobackup:` property, by default to `true`. Use
  `autobackup="child"` for a different value, or `autobackup=None` to not set it (for example for a child that must
  inherit it). On `env.target` they never set it. Use `env.source.set_autobackup()` to change it later in the test.
- `at` is the current time during the run, in seconds after 2010-11-11 00:00:00. Use `DAY`, `MONTH` and `YEAR` for thinner
  tests. A snapshot of our backup is shown as its time (`0`), all other snapshots as their name (`"base"`).
- Use the same dataset name on both sides: `env.target.snapshots("data")` looks at the backup of the source dataset
  `data`.
- Extra arguments of `create()` are options for `zfs create`: `env.source.create("volume", "-V", "10M")`.
- `write()` writes a file with random data. `has_written_data()` tells if that file still exists.
- `env.create_target("second")` makes an extra target path. Use it with `env.backup(target=second_target, at=0)`.
- `backup()` checks that the run succeeds. Use `fails=True` if it must fail. It returns the output of the run.
- `backup()` first does the same run with `--test`. It checks that `--test` changes nothing, and that it predicts the
  exit code, the messages and the commands of the real run. If this check fails, repair the simulation. Use
  `predictable=False` only if a prediction is impossible (for example, a program in a pipe fails).
- Use `all_snapshots()` if the test must prove that nothing else was made or destroyed.
- For special cases, get the real name with `env.source.name("data")` and use `env.shell()`. Do not put a pool name or
  a backup name in a test: they are different in each run.
- Run `zfs-autobackup` only through `env.backup()`. It locks the list of pools, because the program looks at the pools of
  all tests that run at that moment.
- Always annotate `env` with its type, so that editors can complete it.
- The classes are in `regression/zfs_test_environment.py`. Add a helper method there only if more than one test needs it.
  Always import it as `regression.zfs_test_environment`, otherwise Python loads the module two times.

## Branches and releases

- Develop on `master` (version 4.1). The branch `v3.4` is already merged into it. In spite of its name, that branch
  contains 4.0-rc1.
- Publishing a GitHub release builds the package and uploads it to PyPI (`.github/workflows/python-publish.yml`).
- The version number comes from the git tag of that release: the tag `v4.1-beta1` becomes version `4.1-beta1`. The
  workflow writes it to `zfs_autobackup/version.py` before the build. Do not change that file for a release. In the
  source tree the version is always `0.dev0`.
