"""Coordinate capture staging on a trusted cooperative POSIX filesystem."""
from contextlib import ExitStack, contextmanager
import errno
import fcntl
from hashlib import sha256
import os
import re
import shutil
import stat
from uuid import uuid4


PENDING_MARKER = ".capture-target.pending"
RETIREMENT_ATTR = "user.recon.capture-retirement-v1"
ATTR_UNAVAILABLE = {errno.ENOTSUP, errno.ENOSYS, errno.EPERM, errno.EACCES}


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
            stamp_stage(stage, destination)
            pending = stage / PENDING_MARKER
            pending.write_bytes(os.fsencode(destination.name))
            pending.rename(stage / ".capture-target")
        except BaseException:
            os.close(lease)
            shutil.rmtree(stage)
            raise
    try:
        yield stage
    finally:
        try:
            retire_stage(stage, destination)
        finally:
            os.close(lease)


def retirement_tag(destination, identity):
    return f"{identity.st_dev}:{identity.st_ino}:".encode("ascii") + os.fsencode(destination.name)


def stamp_stage(stage, destination):
    """Bind the destination to this directory before a marker boundary."""
    if hasattr(os, "setxattr"):
        try:
            os.setxattr(stage, RETIREMENT_ATTR, retirement_tag(destination, stage.lstat()),
                        follow_symlinks=False)
        except OSError as exc:
            if exc.errno not in ATTR_UNAVAILABLE | {errno.ENOSPC, errno.EDQUOT}:
                raise


def retire_stage(stage, destination):
    """Caller owns the directory lease. Keep the marker until final removal."""
    marker = stage / ".capture-target"
    for child in stage.iterdir():
        if child == marker:
            continue
        if stat.S_ISDIR(child.lstat().st_mode):
            shutil.rmtree(child)
        else:
            child.unlink()
    # Older stages can reach retirement without an initialization stamp.
    stamp_stage(stage, destination)
    with creation_lock(stage.parent):
        marker.unlink()
        stage.rmdir()


def finish_unmarked_stage(stage, destination, lease):
    """Recover an empty stage or its sole unpublished marker under the lease."""
    if not hasattr(os, "getxattr"):
        return False
    try:
        target = os.getxattr(lease, RETIREMENT_ATTR)
    except OSError as exc:
        if exc.errno in ATTR_UNAVAILABLE | {errno.ENODATA, getattr(errno, "ENOATTR", None)}:
            return False
        raise
    if target != retirement_tag(destination, os.fstat(lease)):
        return False
    pending = stage / PENDING_MARKER
    try:
        info = pending.lstat()
    except FileNotFoundError:
        pass
    else:
        expected = os.fsencode(destination.name)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > len(expected):
            return False
        with os.scandir(stage) as children:
            if any(entry.name != PENDING_MARKER for entry in children):
                return False
        if not expected.startswith(pending.read_bytes()):
            return False
        pending.unlink()
    with creation_lock(stage.parent):
        try:
            stage.rmdir()
        except OSError as exc:
            if exc.errno in {errno.ENOTEMPTY, errno.EEXIST}:
                return False
            raise
    return True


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
                recovered = finish_unmarked_stage(stage, destination, lease)
                counts["retired" if recovered else "unrecognized"] += 1
                continue
            if marked:
                retire_stage(stage, destination)
                counts["retired"] += 1
            else:
                counts["unrecognized"] += 1
    return counts
