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
import select
import signal
import stat
import subprocess
import sys
import time

LAUNCH_MODULE_ARGS = ("-m", "tracdap.rt.launch")
TERM_GRACE_SECONDS = 5.0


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


def _cleanup_dir(root_path):
    try:
        st = os.lstat(root_path)
    except OSError:
        return
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        return
    stack = [(root_path, False, False)]
    while stack:
        path, remove_self, expanded = stack.pop()
        if expanded:
            if remove_self:
                try:
                    os.rmdir(path)
                except OSError:
                    pass
            continue
        try:
            os.chmod(path, 0o770)
        except OSError:
            pass
        stack.append((path, remove_self, True))
        try:
            entries = list(os.scandir(path))
        except OSError:
            continue
        for entry in entries:
            try:
                if not entry.is_symlink() and entry.is_dir(follow_symlinks=False):
                    stack.append((entry.path, True, False))
                else:
                    os.unlink(entry.path)
            except OSError:
                pass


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


def _validate_command(args, allowed_prefix=None):
    if args and args[0] == "--":
        args = args[1:]
    if allowed_prefix is not None:
        prefix = tuple(allowed_prefix)
        if len(args) < len(prefix) or tuple(args[:len(prefix)]) != prefix:
            return None, None
        return list(args), args[len(prefix):]
    if len(args) < 3 or not args[0] or tuple(args[1:3]) != LAUNCH_MODULE_ARGS:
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

    pipe_r, pipe_w = os.pipe()
    os.set_blocking(pipe_r, False)
    os.set_blocking(pipe_w, False)
    stop_requested = False

    def _wake(signum, _frame):
        nonlocal stop_requested
        if signum == signal.SIGTERM:
            stop_requested = True
        try:
            os.write(pipe_w, b"x")
        except OSError:
            pass

    prev_sigchld = signal.signal(signal.SIGCHLD, _wake)
    prev_sigterm = signal.signal(signal.SIGTERM, _wake)

    try:
        proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, start_new_session=True)
        poller = select.poll()
        poller.register(pipe_r, select.POLLIN)
        poller.register(stdin_fd, select.POLLIN)

        terminated = False
        while proc.poll() is None:
            if stop_requested:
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
            if stop_requested or stdin_eof:
                _terminate_pgid(proc, term_grace)
                terminated = True
                break

        rc = proc.wait()
        if not terminated and _pgid_alive(proc.pid):
            _terminate_pgid(proc, term_grace)
        return rc if rc >= 0 else 128 + (-rc)
    finally:
        signal.signal(signal.SIGCHLD, prev_sigchld)
        signal.signal(signal.SIGTERM, prev_sigterm)
        os.close(pipe_r)
        os.close(pipe_w)
        if scratch_dir and not persist:
            _cleanup_dir(scratch_dir)


if __name__ == "__main__":
    sys.exit(main())
