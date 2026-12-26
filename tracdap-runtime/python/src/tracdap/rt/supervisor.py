#  Licensed to the Fintech Open Source Foundation (FINOS) under one or
#  more contributor license agreements. See the NOTICE file distributed
#  with this work for additional information regarding copyright ownership.
#  FINOS licenses this file to you under the Apache License, Version 2.0
#  (the "License"); you may not use this file except in compliance with the
#  License. You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

"""POSIX job launch supervisor for LocalBatchExecutor privilege separation."""

import errno
import os
import posixpath
import re
import select
import signal
import stat
import subprocess
import sys
import time

LAUNCH_MODULE_ARGS = ("-m", "tracdap.rt.launch")
PYTHON_BASENAME_RE = re.compile(r"python(3(\.\d+)?)?")
TERM_GRACE_SECONDS = 5.0
KILL_WAIT_SECONDS = 1.0


def _parse_scratch_args(args):
    scratch_dir = None
    persist = False
    i = 0
    while i < len(args):
        arg = args[i]
        if arg == "--scratch-dir-persist":
            persist = True
        elif arg == "--scratch-dir" and i + 1 < len(args):
            scratch_dir = args[i + 1]
            i += 1
        elif arg.startswith("--scratch-dir="):
            scratch_dir = arg.split("=", 1)[1]
        i += 1
    return scratch_dir, persist


def _open_dir_unlocked(name, parent_fd=None, preserve_special=False):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        fd = os.open(name, flags, dir_fd=parent_fd)
    except PermissionError:
        st = os.lstat(name, dir_fd=parent_fd)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            return None
        mode = (stat.S_IMODE(st.st_mode) & ~0o777) | 0o770 if preserve_special else 0o770
        try:
            os.chmod(name, mode, dir_fd=parent_fd, follow_symlinks=False)
        except (NotImplementedError, OSError) as exc:
            # Linux fchmodat rejects AT_SYMLINK_NOFOLLOW (ENOTSUP/EOPNOTSUPP);
            # fallback still verifies (st_dev, st_ino) after O_NOFOLLOW open.
            if isinstance(exc, OSError) and exc.errno not in (errno.ENOTSUP, errno.EOPNOTSUPP):
                raise
            os.chmod(name, mode, dir_fd=parent_fd)
        fd = os.open(name, flags, dir_fd=parent_fd)
        try:
            fst = os.fstat(fd)
            if (fst.st_dev, fst.st_ino) != (st.st_dev, st.st_ino):
                os.close(fd)
                return None
            return fd
        except BaseException:
            os.close(fd)
            raise
    except OSError:
        return None
    try:
        fst = os.fstat(fd)
        mode = (stat.S_IMODE(fst.st_mode) & ~0o777) | 0o770 if preserve_special else 0o770
        os.fchmod(fd, mode)
    except OSError:
        pass
    return fd


def _cleanup_dir(root_path):
    if not posixpath.isabs(root_path) or ".." in root_path.split("/"):
        return
    root_path = posixpath.normpath(root_path)
    if not root_path.strip("/"):
        return
    try:
        root_fd = _open_dir_unlocked(root_path, preserve_special=True)
    except OSError:
        return
    if root_fd is None:
        return
    stack = [(root_fd, None, None, None)]
    try:
        while stack:
            dir_fd, parent_fd, name, subdirs = stack[-1]
            if subdirs is None:
                subdirs = []
                entries = []
                try:
                    with os.scandir(dir_fd) as it:
                        for entry in it:
                            try:
                                is_subdir = not entry.is_symlink() and entry.is_dir(follow_symlinks=False)
                            except OSError:
                                continue
                            entries.append((entry.name, is_subdir))
                except OSError:
                    pass
                for entry_name, is_subdir in entries:
                    if is_subdir:
                        subdirs.append(entry_name)
                    else:
                        try:
                            os.unlink(entry_name, dir_fd=dir_fd)
                        except OSError:
                            pass
                stack[-1] = (dir_fd, parent_fd, name, subdirs)
            if not subdirs:
                stack.pop()
                os.close(dir_fd)
                if parent_fd is not None and name is not None:
                    try:
                        os.rmdir(name, dir_fd=parent_fd)
                    except OSError:
                        pass
                continue
            child_name = subdirs.pop()
            try:
                child_fd = _open_dir_unlocked(child_name, parent_fd=dir_fd)
            except OSError:
                child_fd = None
            if child_fd is not None:
                stack.append((child_fd, dir_fd, child_name, None))
    finally:
        while stack:
            dir_fd, _parent_fd, _name, _subdirs = stack.pop()
            os.close(dir_fd)


def _pgid_alive(pgid):
    try:
        os.killpg(pgid, 0)
        return True
    except (ProcessLookupError, PermissionError):
        return False


def _terminate_pgid(proc, grace_seconds):
    deadline = time.monotonic() + grace_seconds
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError):
        proc.wait()
        return
    try:
        proc.wait(timeout=max(0.0, deadline - time.monotonic()))
    except subprocess.TimeoutExpired:
        pass
    while _pgid_alive(proc.pid) and time.monotonic() < deadline:
        time.sleep(min(0.025, max(0.0, deadline - time.monotonic())))
    if _pgid_alive(proc.pid):
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
    proc.wait()
    kill_deadline = time.monotonic() + KILL_WAIT_SECONDS
    while _pgid_alive(proc.pid) and time.monotonic() < kill_deadline:
        time.sleep(0.02)


def _validate_command(args, allowed_prefix=None):
    """Sanity-check command shape for trusted caller (trac_platform -> trac_runtime privilege drop).

    Path allowlisting beyond an absolute Python interpreter basename is left to the host/sudoers layer.
    """
    if args and args[0] == "--":
        args = args[1:]
    if allowed_prefix is not None:
        prefix = tuple(allowed_prefix)
        if len(args) < len(prefix) or tuple(args[:len(prefix)]) != prefix:
            return None, None
        return list(args), args[len(prefix):]
    if (
        len(args) < 3
        or not posixpath.isabs(args[0])
        or PYTHON_BASENAME_RE.fullmatch(posixpath.basename(args[0])) is None
        or tuple(args[1:3]) != LAUNCH_MODULE_ARGS
    ):
        return None, None
    return list(args), args[3:]


def main(argv=None, allowed_prefix=None, term_grace=TERM_GRACE_SECONDS, stdin_fd=0):
    if os.name != "posix":
        sys.stderr.write("trac-job-launch: POSIX operating system required\n")
        return 126

    os.umask(0o007)
    args = sys.argv[1:] if argv is None else list(argv)

    cmd, extra_args = _validate_command(args, allowed_prefix=allowed_prefix)
    if cmd is None:
        sys.stderr.write("trac-job-launch: disallowed command\n")
        return 126

    scratch_dir, persist = _parse_scratch_args(extra_args)

    pipe_r = None
    pipe_w = None
    prev_handlers = {}
    stop_signals = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)
    stop_signal = None
    proc = None
    terminated = False

    try:
        pipe_r, pipe_w = os.pipe()
        os.set_blocking(pipe_r, False)
        os.set_blocking(pipe_w, False)

        def _wake(signum, _frame):
            nonlocal stop_signal
            if signum in stop_signals and stop_signal is None:
                stop_signal = signum
            try:
                os.write(pipe_w, b"x")
            except OSError:
                pass

        for sig in (signal.SIGCHLD, *stop_signals):
            prev_handlers[sig] = signal.signal(sig, _wake)

        if stop_signal is not None:
            return 128 + stop_signal

        try:
            proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, start_new_session=True)
        except OSError as exc:
            sys.stderr.write(f"trac-job-launch: failed to exec {cmd[0]}: {exc}\n")
            return 127 if exc.errno == errno.ENOENT else 126

        poller = select.poll()
        poller.register(pipe_r, select.POLLIN)
        poller.register(stdin_fd, select.POLLIN)

        while proc.poll() is None:
            if stop_signal is not None:
                _terminate_pgid(proc, term_grace)
                terminated = True
                break
            try:
                events = poller.poll(100)
            except InterruptedError:
                continue
            stdin_eof = False
            for fd, mask in events:
                if fd == pipe_r:
                    try:
                        while os.read(pipe_r, 4096):
                            pass
                    except OSError:
                        pass
                elif fd == stdin_fd:
                    if mask & select.POLLIN:
                        try:
                            data = os.read(stdin_fd, 4096)
                            if data == b"":
                                stdin_eof = True
                        except OSError as exc:
                            if exc.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EINTR):
                                stdin_eof = True
                    elif mask & (select.POLLHUP | select.POLLERR | select.POLLNVAL):
                        stdin_eof = True
            if proc.poll() is not None:
                break
            if stop_signal is not None or stdin_eof:
                _terminate_pgid(proc, term_grace)
                terminated = True
                break

        rc = proc.wait()
        if not terminated and _pgid_alive(proc.pid):
            _terminate_pgid(proc, term_grace)
            terminated = True
        return rc if rc >= 0 else 128 + (-rc)
    finally:
        try:
            for sig in stop_signals:
                if sig in prev_handlers:
                    signal.signal(sig, signal.SIG_IGN)
            if signal.SIGCHLD in prev_handlers:
                signal.signal(signal.SIGCHLD, prev_handlers[signal.SIGCHLD])
            if proc is not None and not terminated and (proc.poll() is None or _pgid_alive(proc.pid)):
                _terminate_pgid(proc, term_grace)
            if pipe_r is not None:
                os.close(pipe_r)
            if pipe_w is not None:
                os.close(pipe_w)
            if scratch_dir and not persist:
                _cleanup_dir(scratch_dir)
        finally:
            for sig in stop_signals:
                if sig in prev_handlers:
                    signal.signal(sig, prev_handlers[sig])


if __name__ == "__main__":
    sys.exit(main())
