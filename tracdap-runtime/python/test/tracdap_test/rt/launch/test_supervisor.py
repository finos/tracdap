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

import os
import pathlib
import signal
import stat
import sys
import tempfile
import threading
import time
import unittest

import tracdap.rt.supervisor as supervisor


def _wait_file(path, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return
        time.sleep(0.02)
    raise AssertionError(f"Timed out waiting for {path}")


class SupervisorTest(unittest.TestCase):
    def setUp(self):
        if os.name == "posix":
            self._orig_umask = os.umask(0o022)
            os.umask(self._orig_umask)

    def tearDown(self):
        if os.name == "posix":
            os.umask(self._orig_umask)

    def _run_with_pipe(self, argv, allowed_prefix, term_grace=5.0, on_ready=None):
        r_fd, w_fd = os.pipe()
        w_lock = threading.Lock()
        w_closed = False

        def close_stdin():
            nonlocal w_closed
            with w_lock:
                if not w_closed:
                    w_closed = True
                    os.close(w_fd)

        errors = []
        t = None
        if on_ready is not None:
            def _worker():
                try:
                    on_ready(close_stdin)
                except BaseException as exc:
                    errors.append(exc)
                    close_stdin()
            t = threading.Thread(target=_worker, daemon=True)
            t.start()
        try:
            rc = supervisor.main(
                argv=argv,
                allowed_prefix=allowed_prefix,
                term_grace=term_grace,
                stdin_fd=r_fd,
            )
            if t is not None:
                t.join(timeout=5.0)
                self.assertFalse(t.is_alive(), "on_ready thread did not finish")
            if errors:
                raise errors[0]
            return rc
        finally:
            close_stdin()
            os.close(r_fd)

    def test_validate_command_and_scratch_parsing(self):
        cmd, extra = supervisor._validate_command(
            ["/custom/venv/bin/python", "-m", "tracdap.rt.launch", "--scratch-dir", "/tmp/s"]
        )
        self.assertEqual(["/custom/venv/bin/python", "-m", "tracdap.rt.launch", "--scratch-dir", "/tmp/s"], cmd)
        self.assertEqual(("/tmp/s", False), supervisor._parse_scratch_args(extra))

        cmd2, extra2 = supervisor._validate_command(
            ["--", "/usr/bin/python3.12", "-m", "tracdap.rt.launch", "--scratch-dir=/tmp/s2", "--scratch-dir-persist"]
        )
        self.assertEqual("/usr/bin/python3.12", cmd2[0])
        self.assertEqual(("/tmp/s2", True), supervisor._parse_scratch_args(extra2))

        for bad_argv in (
            [],
            ["/bin/sh", "-c", "id"],
            ["/bin/sh", "-m", "tracdap.rt.launch"],
            ["/tmp/evil", "-m", "tracdap.rt.launch"],
            ["python3", "-m", "tracdap.rt.launch"],
            ["/custom/venv/bin/python", "-c", "print(1)"],
            ["", "-m", "tracdap.rt.launch"],
            ["/custom/venv/bin/python", "-m", "other.mod"],
        ):
            self.assertEqual((None, None), supervisor._validate_command(bad_argv))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_rejects_disallowed_commands(self):
        for bad_argv in (
            [],
            ["/bin/sh", "-c", "id"],
            ["/bin/sh", "-m", "tracdap.rt.launch"],
            ["python3", "-m", "tracdap.rt.launch"],
            ["/usr/bin/python3", "-c", "print(1)"],
            ["/usr/bin/python3", "-m", "other.mod"],
        ):
            self.assertEqual(126, supervisor.main(argv=bad_argv))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_umask_and_normal_exit_code(self):
        with tempfile.TemporaryDirectory() as tmp:
            created_file = os.path.join(tmp, "out.txt")
            created_dir = os.path.join(tmp, "subdir")
            code = (
                "import os, sys; "
                f"os.mkdir({created_dir!r}); "
                f"open({created_file!r}, 'w').write('ok'); "
                "sys.exit(7)"
            )
            prefix = (sys.executable, "-c")
            rc = self._run_with_pipe([*prefix, code], allowed_prefix=prefix)
            self.assertEqual(7, rc)
            self.assertEqual(0o770, stat.S_IMODE(os.stat(created_dir).st_mode) & 0o777)
            self.assertEqual(0o660, stat.S_IMODE(os.stat(created_file).st_mode) & 0o777)

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_stdin_eof_terminates_process_group_and_escalates_sigkill(self):
        with tempfile.TemporaryDirectory() as tmp:
            gc_ready = os.path.join(tmp, "gc_ready")
            ready = os.path.join(tmp, "ready")
            child_pid_file = os.path.join(tmp, "grandchild.pid")
            gc_code = (
                "import signal, time; "
                "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                f"open({gc_ready!r}, 'w').write('ok'); "
                "time.sleep(60)"
            )
            code = (
                "import os, signal, subprocess, sys, time; "
                "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                f"gc = subprocess.Popen([sys.executable, '-c', {gc_code!r}]); "
                f"open({child_pid_file!r}, 'w').write(str(gc.pid)); "
                f"open({ready!r}, 'w').write('ok'); "
                "time.sleep(60)"
            )
            prefix = (sys.executable, "-c")

            def _close_after_ready(close_stdin):
                _wait_file(ready)
                _wait_file(gc_ready)
                close_stdin()

            rc = self._run_with_pipe(
                [*prefix, code],
                allowed_prefix=prefix,
                term_grace=0.3,
                on_ready=_close_after_ready,
            )
            self.assertEqual(128 + 9, rc)
            self._assert_pid_exited(int(pathlib.Path(child_pid_file).read_text().strip()))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_sigterm_terminates_process_group(self):
        with tempfile.TemporaryDirectory() as tmp:
            gc_ready = os.path.join(tmp, "gc_ready")
            ready = os.path.join(tmp, "ready")
            child_pid_file = os.path.join(tmp, "grandchild.pid")
            gc_code = (
                "import signal, time; "
                "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                f"open({gc_ready!r}, 'w').write('ok'); "
                "time.sleep(60)"
            )
            code = (
                "import signal, subprocess, sys, time; "
                "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                f"gc = subprocess.Popen([sys.executable, '-c', {gc_code!r}]); "
                f"open({child_pid_file!r}, 'w').write(str(gc.pid)); "
                f"open({ready!r}, 'w').write('ok'); "
                "time.sleep(60)"
            )
            prefix = (sys.executable, "-c")

            def _send_sigterm(_close_stdin):
                _wait_file(ready)
                _wait_file(gc_ready)
                os.kill(os.getpid(), signal.SIGTERM)

            rc = self._run_with_pipe(
                [*prefix, code],
                allowed_prefix=prefix,
                term_grace=0.3,
                on_ready=_send_sigterm,
            )
            self.assertEqual(128 + 9, rc)
            self._assert_pid_exited(int(pathlib.Path(child_pid_file).read_text().strip()))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_stdin_eof_kills_grandchild_when_direct_child_exits_on_sigterm(self):
        with tempfile.TemporaryDirectory() as tmp:
            gc_ready = os.path.join(tmp, "gc_ready")
            ready = os.path.join(tmp, "ready")
            child_pid_file = os.path.join(tmp, "grandchild.pid")
            gc_code = (
                "import signal, time; "
                "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                f"open({gc_ready!r}, 'w').write('ok'); "
                "time.sleep(60)"
            )
            code = (
                "import signal, subprocess, sys, time; "
                f"gc = subprocess.Popen([sys.executable, '-c', {gc_code!r}]); "
                f"open({child_pid_file!r}, 'w').write(str(gc.pid)); "
                "signal.signal(signal.SIGTERM, lambda *_: sys.exit(0)); "
                f"open({ready!r}, 'w').write('ok'); "
                "time.sleep(60)"
            )
            prefix = (sys.executable, "-c")

            def _close_after_ready(close_stdin):
                _wait_file(ready)
                _wait_file(gc_ready)
                close_stdin()

            rc = self._run_with_pipe(
                [*prefix, code],
                allowed_prefix=prefix,
                term_grace=1.5,
                on_ready=_close_after_ready,
            )
            self.assertEqual(0, rc)
            self._assert_pid_exited(int(pathlib.Path(child_pid_file).read_text().strip()))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_normal_exit_terminates_orphaned_grandchild(self):
        with tempfile.TemporaryDirectory() as tmp:
            gc_ready = os.path.join(tmp, "gc_ready")
            child_pid_file = os.path.join(tmp, "grandchild.pid")
            gc_code = (
                "import signal, time; "
                "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                f"open({gc_ready!r}, 'w').write('ok'); "
                "time.sleep(60)"
            )
            code = (
                "import os, subprocess, sys, time; "
                f"gc = subprocess.Popen([sys.executable, '-c', {gc_code!r}]); "
                f"open({child_pid_file!r}, 'w').write(str(gc.pid)); "
                f"deadline = time.monotonic() + 5.0\n"
                f"while not os.path.exists({gc_ready!r}) and time.monotonic() < deadline: time.sleep(0.02)\n"
                "sys.exit(0)"
            )
            prefix = (sys.executable, "-c")
            rc = self._run_with_pipe([*prefix, code], allowed_prefix=prefix, term_grace=0.3)
            self.assertEqual(0, rc)
            self._assert_pid_exited(int(pathlib.Path(child_pid_file).read_text().strip()))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_scratch_cleanup_unlocks_dirs_skips_symlinks_and_honours_persist(self):
        with tempfile.TemporaryDirectory() as tmp:
            external = os.path.join(tmp, "external")
            os.mkdir(external)
            keep_file = os.path.join(external, "keep.txt")
            pathlib.Path(keep_file).write_text("keep")

            # Form 1: --scratch-dir <path> with locked root and locked subdir + symlink
            scratch1 = os.path.join(tmp, "scratch1")
            os.mkdir(scratch1)
            locked1 = os.path.join(scratch1, "locked")
            os.mkdir(locked1, 0o700)
            pathlib.Path(os.path.join(locked1, "secret.txt")).write_text("x")
            os.chmod(locked1, 0o000)
            os.symlink(external, os.path.join(scratch1, "extlink"))
            os.chmod(scratch1, 0o000)

            prefix = (sys.executable, "-c")
            rc = self._run_with_pipe([*prefix, "pass", "--scratch-dir", scratch1], allowed_prefix=prefix)
            self.assertEqual(0, rc)
            self.assertEqual([], os.listdir(scratch1))
            self.assertTrue(os.path.exists(keep_file))

            # Form 2: --scratch-dir=<path>
            scratch2 = os.path.join(tmp, "scratch2")
            os.mkdir(scratch2)
            os.mkdir(os.path.join(scratch2, "locked"), 0o500)
            rc = self._run_with_pipe([*prefix, "pass", f"--scratch-dir={scratch2}"], allowed_prefix=prefix)
            self.assertEqual(0, rc)
            self.assertEqual([], os.listdir(scratch2))

            # Form 3: --scratch-dir-persist retains files
            scratch3 = os.path.join(tmp, "scratch3")
            os.mkdir(scratch3)
            persisted = os.path.join(scratch3, "keep-me.txt")
            pathlib.Path(persisted).write_text("stay")
            rc = self._run_with_pipe(
                [*prefix, "pass", "--scratch-dir", scratch3, "--scratch-dir-persist"],
                allowed_prefix=prefix,
            )
            self.assertEqual(0, rc)
            self.assertTrue(os.path.exists(persisted))

            # Form 4: symlink root with trailing / or /. and relative/traversal paths must not delete target
            symlink_root = os.path.join(tmp, "symlink_root")
            os.symlink(external, symlink_root)
            for unsafe_path in (
                symlink_root + "/",
                symlink_root + "/.",
                symlink_root + "/./",
                os.path.join(scratch3, "..", "external"),
                ".",
                "..",
                "/",
                "//",
                "//.",
            ):
                rc = self._run_with_pipe(
                    [*prefix, "pass", "--scratch-dir", unsafe_path],
                    allowed_prefix=prefix,
                )
                self.assertEqual(0, rc)
                self.assertTrue(os.path.exists(keep_file))

    def _assert_pid_exited(self, pid, timeout=2.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return
            try:
                stat_text = pathlib.Path(f"/proc/{pid}/stat").read_text()
                if stat_text.rsplit(")", 1)[1].split()[0] == "Z":
                    return
            except OSError:
                pass
            time.sleep(0.02)
        self.fail(f"Process {pid} survived termination")


if __name__ == "__main__":
    unittest.main()
