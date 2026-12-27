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
import stat
import subprocess
import sys
import tempfile
import time
import unittest

import tracdap.rt.supervisor as supervisor

_RUNNER = (
    "import pathlib, sys; ns = {}; "
    "exec(pathlib.Path(sys.argv[1]).read_text(encoding='utf-8'), ns); "
    "ns['TERM_GRACE_SECONDS'] = float(sys.argv[2]); "
    "sys.exit(ns['main'](sys.argv[3:]))"
)


def _wait_file(path, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return
        time.sleep(0.02)
    raise AssertionError(f"Timed out waiting for {path}")


class SupervisorTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._stub_tmp = tempfile.TemporaryDirectory()
        stub_root = pathlib.Path(cls._stub_tmp.name)
        pkg = stub_root / "tracdap" / "rt" / "launch"
        pkg.mkdir(parents=True)
        for p in (stub_root / "tracdap", stub_root / "tracdap" / "rt", pkg):
            (p / "__init__.py").write_text("", encoding="utf-8")
        (pkg / "__main__.py").write_text("import os; exec(os.environ['SUPERVISOR_TEST_CODE'])\n", encoding="utf-8")
        cls._stub_dir = str(stub_root)
        if os.name == "posix" and supervisor.PYTHON_BASENAME_RE.fullmatch(os.path.basename(sys.executable)) is None:
            cls._python_exe = str(stub_root / "python3")
            os.symlink(sys.executable, cls._python_exe)
        else:
            cls._python_exe = sys.executable

    @classmethod
    def tearDownClass(cls):
        cls._stub_tmp.cleanup()

    def _spawn(self, code, extra_args=(), term_grace=0.3):
        env = {**os.environ, "PYTHONPATH": self._stub_dir, "SUPERVISOR_TEST_CODE": code}
        cmd = [
            sys.executable, "-c", _RUNNER, supervisor.__file__, str(term_grace),
            self._python_exe, "-m", "tracdap.rt.launch", *extra_args,
        ]
        return subprocess.Popen(cmd, stdin=subprocess.PIPE, env=env)

    def _run_stub(self, code, extra_args=(), term_grace=0.3):
        proc = self._spawn(code, extra_args=extra_args, term_grace=term_grace)
        try:
            return proc.wait(timeout=10.0)
        finally:
            if proc.stdin:
                proc.stdin.close()

    def _run_grandchild_case(self, direct_sigterm, trigger=None, term_grace=0.3):
        with tempfile.TemporaryDirectory() as tmp:
            gc_ready, ready, pid_file = (os.path.join(tmp, n) for n in ("gc_ready", "ready", "grandchild.pid"))
            gc_code = (
                f"import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                f"open({gc_ready!r}, 'w').write('ok'); time.sleep(60)"
            )
            body = (
                f"d = time.monotonic() + 5.0\n"
                f"while not os.path.exists({gc_ready!r}) and time.monotonic() < d: time.sleep(0.02)\n"
                f"sys.exit(0)"
                if trigger is None
                else f"signal.signal(signal.SIGTERM, {direct_sigterm}); open({ready!r}, 'w').write('ok'); time.sleep(60)"
            )
            code = (
                f"import os, signal, subprocess, sys, time\n"
                f"gc = subprocess.Popen([sys.executable, '-c', {gc_code!r}])\n"
                f"open({pid_file!r}, 'w').write(str(gc.pid))\n{body}"
            )
            proc = self._spawn(code, term_grace=term_grace)
            try:
                if trigger is not None:
                    _wait_file(ready)
                    _wait_file(gc_ready)
                    trigger(proc)
                rc = proc.wait(timeout=10.0)
            finally:
                if proc.stdin:
                    proc.stdin.close()
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5.0)
            self._assert_pid_exited(int(pathlib.Path(pid_file).read_text().strip()))
            return rc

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

        bad_cmds = (
            [], ["/bin/sh", "-c", "id"], ["/bin/sh", "-m", "tracdap.rt.launch"],
            ["/tmp/evil", "-m", "tracdap.rt.launch"], ["python3", "-m", "tracdap.rt.launch"],
            ["/custom/venv/bin/python", "-c", "print(1)"], ["", "-m", "tracdap.rt.launch"],
            ["/custom/venv/bin/python", "-m", "other.mod"],
        )
        for bad in bad_cmds:
            self.assertEqual((None, None), supervisor._validate_command(bad))
            if os.name == "posix":
                self.assertEqual(126, supervisor.main(argv=bad))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_umask_and_normal_exit_code(self):
        with tempfile.TemporaryDirectory() as tmp:
            f, d = os.path.join(tmp, "out.txt"), os.path.join(tmp, "subdir")
            code = f"import os, sys; os.mkdir({d!r}); open({f!r}, 'w').write('ok'); sys.exit(7)"
            self.assertEqual(7, self._run_stub(code))
            self.assertEqual(0o770, stat.S_IMODE(os.stat(d).st_mode) & 0o777)
            self.assertEqual(0o660, stat.S_IMODE(os.stat(f).st_mode) & 0o777)

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_stdin_eof_terminates_process_group_and_escalates_sigkill(self):
        self.assertEqual(128 + 9, self._run_grandchild_case("signal.SIG_IGN", trigger=lambda p: p.stdin.close()))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_sigterm_terminates_process_group(self):
        self.assertEqual(128 + 9, self._run_grandchild_case("signal.SIG_IGN", trigger=lambda p: p.terminate()))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_stdin_eof_kills_grandchild_when_direct_child_exits_on_sigterm(self):
        self.assertEqual(0, self._run_grandchild_case("lambda *_: sys.exit(0)", trigger=lambda p: p.stdin.close(), term_grace=1.5))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_normal_exit_terminates_orphaned_grandchild(self):
        self.assertEqual(0, self._run_grandchild_case(None, trigger=None))

    @unittest.skipIf(os.name != "posix", "POSIX-only supervisor")
    def test_scratch_cleanup_unlocks_dirs_skips_symlinks_and_honours_persist(self):
        with tempfile.TemporaryDirectory() as tmp:
            external = os.path.join(tmp, "external")
            os.mkdir(external)
            keep_file = os.path.join(external, "keep.txt")
            pathlib.Path(keep_file).write_text("keep")

            s1, s2, s3 = (os.path.join(tmp, n) for n in ("scratch1", "scratch2", "scratch3"))
            for s in (s1, s2, s3):
                os.mkdir(s)
            locked1 = os.path.join(s1, "locked")
            os.mkdir(locked1, 0o700)
            pathlib.Path(os.path.join(locked1, "secret.txt")).write_text("x")
            os.chmod(locked1, 0o000)
            os.symlink(external, os.path.join(s1, "extlink"))
            os.chmod(s1, 0o000)
            self.assertEqual(0, self._run_stub("pass", ("--scratch-dir", s1)))
            self.assertEqual([], os.listdir(s1))
            self.assertTrue(os.path.exists(keep_file))

            os.mkdir(os.path.join(s2, "locked"), 0o500)
            self.assertEqual(0, self._run_stub("pass", (f"--scratch-dir={s2}",)))
            self.assertEqual([], os.listdir(s2))

            persisted = os.path.join(s3, "keep-me.txt")
            pathlib.Path(persisted).write_text("stay")
            self.assertEqual(0, self._run_stub("pass", ("--scratch-dir", s3, "--scratch-dir-persist")))
            self.assertTrue(os.path.exists(persisted))

            symlink_root = os.path.join(tmp, "symlink_root")
            os.symlink(external, symlink_root)
            for unsafe in (symlink_root + "/", symlink_root + "/.", symlink_root + "/./",
                           os.path.join(s3, "..", "external"), ".", "..", "/", "//", "//."):
                self.assertEqual(0, self._run_stub("pass", ("--scratch-dir", unsafe)))
                self.assertTrue(os.path.exists(keep_file))

    def _assert_pid_exited(self, pid, timeout=2.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return
            try:
                if pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] == "Z":
                    return
            except OSError:
                pass
            time.sleep(0.02)
        self.fail(f"Process {pid} survived termination")


if __name__ == "__main__":
    unittest.main()
