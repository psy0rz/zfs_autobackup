"""Encrypted datasets on the source and/or the target."""
from __future__ import annotations

import os

import pytest

from regression.zfs_test_environment import ZfsTestDatasets, ZfsTestEnvironment
from zfs_autobackup.util import is_illumos


def encryption_options(env: ZfsTestEnvironment, key_name: str) -> list[str]:
    """Create a key, and return the zfs create options to use it. The key stays available for zfs load-key."""
    key_path = os.path.join(env.directory, key_name + ".key")
    with open(key_path, "wb") as key_file:
        key_file.write(os.urandom(32))
    return ["-o", "encryption=on", "-o", "keyformat=raw", "-o", "keylocation=file://" + key_path]


def create_encrypted_target(env: ZfsTestEnvironment) -> ZfsTestDatasets:
    return env.create_target("encrypted_target", *encryption_options(env, "target"))


def encrypted_with(target: ZfsTestDatasets, dataset: str) -> str | None:
    """Which key is used: "source" if it still has its own key, "target" if it uses the key of the target path, or None
    if it's not encrypted."""
    encryption_root = target.property(dataset, "encryptionroot")
    return {target.name(dataset): "source", target.path: "target", "-": None}[encryption_root]


@pytest.mark.parametrize("options, target_is_encrypted, plain_result, encrypted_result", [
    # raw: everything stays as it is
    ([], False, None, "source"),
    ([], True, None, "source"),
    # properties can't be sent when decrypting, so zfs uses the encryption of the target path if it has any
    (["--decrypt"], False, None, None),
    (["--decrypt"], True, None, "target"),
    # only encrypts what isn't encrypted yet, if the target path is encrypted
    (["--encrypt"], False, None, "source"),
    (["--encrypt"], True, "target", "source"),
    (["--decrypt", "--encrypt"], False, None, None),
    (["--decrypt", "--encrypt"], True, "target", "target"),
], ids=["raw", "raw_to_encrypted", "decrypt", "decrypt_to_encrypted", "encrypt", "encrypt_to_encrypted", "reencrypt",
        "reencrypt_to_encrypted"])
def test_encryption_modes(env: ZfsTestEnvironment, options: list[str], target_is_encrypted: bool,
                          plain_result: str | None, encrypted_result: str | None):
    """All the combinations of --decrypt and --encrypt, with a plain and with an encrypted target path."""
    if is_illumos() and target_is_encrypted and plain_result is None:
        pytest.skip("OmniOS can't receive a plain dataset below an encrypted one, so the user has to use --encrypt")

    env.source.create("plain")
    env.source.create("encrypted", *encryption_options(env, "source"))
    target = create_encrypted_target(env) if target_is_encrypted else env.target

    # Without --clear-mountpoint the second backup fails: zfs already changes an encrypted dataset by mounting it.
    env.backup("--clear-mountpoint", *options, target=target, at=0)
    env.backup("--clear-mountpoint", *options, "--allow-empty", target=target, at=1)

    assert target.all_snapshots() == {"plain": [0, 1], "encrypted": [0, 1]}
    assert encrypted_with(target, "plain") == plain_result
    assert encrypted_with(target, "encrypted") == encrypted_result


def test_raw_send_does_not_need_the_key(env: ZfsTestEnvironment):
    """The data stays encrypted during the transfer, so the key of the source doesn't have to be loaded."""
    env.source.create("encrypted", *encryption_options(env, "source"))
    env.shell("zfs unmount {dataset}; zfs unload-key {dataset}".format(dataset=env.source.name("encrypted")))

    env.backup(at=0)
    env.backup("--allow-empty", at=1)

    assert env.target.snapshots("encrypted") == [0, 1]


def test_every_newer_snapshot_is_incompatible_with_raw(env: ZfsTestEnvironment):
    """Normally a target snapshot without changes is no problem, but it is for a raw send. (issue #219)"""
    env.source.create("encrypted", *encryption_options(env, "source"))
    env.backup(at=0)
    env.target.snapshot("encrypted@newer")

    assert "@newer: Incompatible snapshot" in env.backup("--allow-empty", at=1, fails=True)
    env.backup("--no-snapshot", "--destroy-incompatible-snapshots", at=2)

    assert env.target.snapshots("encrypted") == [0, 1]


def test_resume_without_the_key_of_the_target(env: ZfsTestEnvironment):
    """This should give a normal error, and it should be possible to resume after the key is loaded."""
    env.source.create("data")
    target = create_encrypted_target(env)
    env.backup("--encrypt", "--clear-mountpoint", target=target, at=0)
    env.leave_partial_receive("data", at=1, target=target)

    env.shell("zfs unmount {path}; zfs unload-key {path}".format(path=target.path))
    env.backup("--encrypt", target=target, at=2, fails=True, predictable=False)

    env.shell("zfs load-key " + target.path)
    assert target.name("data") + " (resuming)\n" in env.backup("--encrypt", target=target, at=3)
    assert target.snapshots("data") == [0, 1]
