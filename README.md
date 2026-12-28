# ZFS autobackup

[![Tests on Ubuntu](https://github.com/psy0rz/zfs_autobackup/actions/workflows/regression-ubuntu.yml/badge.svg?branch=master)](https://github.com/psy0rz/zfs_autobackup/actions/workflows/regression-ubuntu.yml?query=branch%3Amaster)
[![Tests on Debian](https://github.com/psy0rz/zfs_autobackup/actions/workflows/regression-debian.yml/badge.svg?branch=master)](https://github.com/psy0rz/zfs_autobackup/actions/workflows/regression-debian.yml?query=branch%3Amaster)
[![Tests on Alpine](https://github.com/psy0rz/zfs_autobackup/actions/workflows/regression-alpine.yml/badge.svg?branch=master)](https://github.com/psy0rz/zfs_autobackup/actions/workflows/regression-alpine.yml?query=branch%3Amaster)
[![Tests on FreeBSD](https://github.com/psy0rz/zfs_autobackup/actions/workflows/regression-freebsd.yml/badge.svg?branch=master)](https://github.com/psy0rz/zfs_autobackup/actions/workflows/regression-freebsd.yml?query=branch%3Amaster)
[![Tests on OmniOS](https://github.com/psy0rz/zfs_autobackup/actions/workflows/regression-omnios.yml/badge.svg?branch=master)](https://github.com/psy0rz/zfs_autobackup/actions/workflows/regression-omnios.yml?query=branch%3Amaster)

[![Coverage Status](https://coveralls.io/repos/github/psy0rz/zfs_autobackup/badge.svg?branch=master)](https://coveralls.io/github/psy0rz/zfs_autobackup?branch=master)  [![Python Package](https://github.com/psy0rz/zfs_autobackup/actions/workflows/python-publish.yml/badge.svg)](https://pypi.org/project/zfs-autobackup/)
[![CodeQL](https://github.com/psy0rz/zfs_autobackup/actions/workflows/codeql-analysis.yml/badge.svg)](https://github.com/psy0rz/zfs_autobackup/actions/workflows/codeql-analysis.yml)

## Introduction

ZFS-autobackup tries to be the most reliable and easiest to use tool, while having all the features.

You can either use it as a **backup** tool, **replication** tool or **snapshot** tool.

There are no config files: just test your command on the commandline and copy/paste it to a cron or script. Use
`--test` to see what it will do without changing anything, and `--debug` to see the actual ZFS commands it runs.

## How it works

Mark the datasets you want to back up with a ZFS property, and run zfs-autobackup:

![Source datasets with the autobackup property are sent to the target](doc/how-big-picture.svg)

After the first full backup, every run only sends the changes since the last snapshot that both sides have:

![Only the diff since the common snapshot is sent](doc/how-snapshots.svg)

Install it on one machine only. It reaches the other side over SSH, so it works local, push, pull or pull+push:

![Local, push, pull and pull+push](doc/how-connect.svg)

## Features

* Works across most operating systems that support ZFS
* Low learning curve: no complex daemons or services, no additional software or networking needed.
* Plays nicely with existing replication systems. (Like Proxmox HA)
* Creates consistent snapshots. (takes all snapshots at once, atomically.)
* Also supports complex backup geometries.
* ZFS encryption support: Can decrypt / encrypt or even re-encrypt datasets during transfer.
* Supports sending with compression. (Using pigz, zstd etc)
* IO buffering to speed up transfer.
* Bandwidth rate limiting.
* Multiple backups from and to the same datasets are no problem.
* Replicates clones, and keeps the clone relationship on the target.
* Resilient to errors.
* Ability to manually 'finish' failed backups to see what's going on.
* Uses progressive thinning for older snapshots.
* Uses bookmarks and holds to protect the snapshots it needs.
* Automatic resuming of failed transfers.
* Easy migration from other zfs backup systems to zfs-autobackup.
* Gracefully handles datasets that no longer exist on source.
* Complete and clean logging.
* Includes zfs-check to verify your backups.
* All code is regression tested against actual ZFS environments.
* Easy installation:
    * Just install zfs-autobackup via pip.
    * Written in python and uses zfs-commands, no special 3rd party dependencies or compiled libraries needed.

## Getting started

Please look at our wiki to [Get started](https://github.com/psy0rz/zfs_autobackup/wiki).

Or read the [Full manual](https://github.com/psy0rz/zfs_autobackup/wiki/Manual).

## Sponsor list

This project was sponsored by:

* https://rsync.net
* [DatuX](https://www.datux.nl)
