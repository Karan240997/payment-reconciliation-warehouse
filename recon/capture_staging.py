"""Coordinate capture staging on a trusted cooperative POSIX filesystem."""
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import os
import re
import shutil
import stat
from uuid import uuid4


def stage_prefix(destination):
    return ".recon-capture-" + sha256(os.fsencode(destination.name)).hexdigest() + "-"


@contextmanager
def directory_fd(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        yield fd
    finally:
        os.close(fd)


@contextmanager
def creation_lock(parent):
    # Creation and lease acquisition must be indivisible to competing cleaners.
    with directory_fd(parent.resolve()) as fd:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield


@contextmanager
def capture_stage(destination):
    parent = destination.parent
    stage = parent / (stage_prefix(destination) + uuid4().hex)
    with creation_lock(parent):
        stage.mkdir(mode=0o700)
        lease = os.open(stage, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(lease, fcntl.LOCK_EX)
            (stage / ".capture-target").write_bytes(os.fsencode(destination.name))
        except BaseException:
            os.close(lease)
            shutil.rmtree(stage)
            raise
    try:
        yield stage
    finally:
        try:
            with creation_lock(parent):
                shutil.rmtree(stage)
        finally:
            os.close(lease)


def clean_stages(destination):
    """Remove only marked, idle staging directories for this archive name."""
    counts = dict(retired=0, active=0, unrecognized=0)
    prefix = stage_prefix(destination)
    with creation_lock(destination.parent):
        for stage in destination.parent.iterdir():
            suffix = stage.name.removeprefix(prefix)
            if (stage == destination or not stage.name.startswith(prefix)
                    or not re.fullmatch("[0-9a-f]{32}", suffix)):
                continue
            if not stat.S_ISDIR(stage.lstat().st_mode):
                counts["unrecognized"] += 1
                continue
            with directory_fd(stage) as lease:
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    counts["active"] += 1
                    continue
                marker = stage / ".capture-target"
                try:
                    marked = (stat.S_ISREG(marker.lstat().st_mode)
                              and marker.read_bytes() == os.fsencode(destination.name))
                except FileNotFoundError:
                    marked = False
                if not marked:
                    counts["unrecognized"] += 1
                    continue
                shutil.rmtree(stage)
                counts["retired"] += 1
    return counts
