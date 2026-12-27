"""Coordinate capture staging on a trusted cooperative POSIX filesystem."""
from contextlib import ExitStack, contextmanager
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
            retire_stage(stage)
        finally:
            os.close(lease)


def retire_stage(stage):
    """Caller owns the directory lease. Keep the marker until final removal."""
    marker = stage / ".capture-target"
    for child in stage.iterdir():
        if child == marker:
            continue
        if stat.S_ISDIR(child.lstat().st_mode):
            shutil.rmtree(child)
        else:
            child.unlink()
    with creation_lock(stage.parent):
        marker.unlink()
        stage.rmdir()


def clean_stages(destination):
    """Remove marked, idle stages observed during this pass."""
    counts = dict(retired=0, active=0, unrecognized=0)
    prefix = stage_prefix(destination)
    for stage in destination.parent.iterdir():
        if stage == destination or not stage.name.startswith(prefix):
            continue
        if not re.fullmatch("[0-9a-f]{32}", stage.name[len(prefix):]):
            continue
        with ExitStack() as locks:
            with creation_lock(destination.parent):
                try:
                    mode = stage.lstat().st_mode
                except FileNotFoundError:
                    continue  # Another cleaner or publisher finished first.
                if not stat.S_ISDIR(mode):
                    counts["unrecognized"] += 1
                    continue
                lease = locks.enter_context(directory_fd(stage))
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
            if marked:
                retire_stage(stage)
                counts["retired"] += 1
            else:
                counts["unrecognized"] += 1
    return counts
