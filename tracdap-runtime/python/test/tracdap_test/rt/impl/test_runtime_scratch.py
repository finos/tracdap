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
import tempfile
import unittest
import unittest.mock as mock

import tracdap.rt.config as cfg
import tracdap.rt.exceptions as ex
import tracdap.rt._impl.runtime as runtime  # noqa
import tracdap.rt._impl.core.util as util  # noqa


class RuntimeScratchDirTest(unittest.TestCase):

    def setUp(self) -> None:
        self.base_dir = pathlib.Path(tempfile.mkdtemp(prefix="tracdap_test_scratch_"))
        self._orig_tmpdir = os.environ.get("TMPDIR")
        self._orig_home = os.environ.get("HOME")
        self._orig_tempdir = tempfile.tempdir

    def tearDown(self) -> None:
        if self._orig_tmpdir is None:
            os.environ.pop("TMPDIR", None)
        else:
            os.environ["TMPDIR"] = self._orig_tmpdir

        if self._orig_home is None:
            os.environ.pop("HOME", None)
        else:
            os.environ["HOME"] = self._orig_home

        tempfile.tempdir = self._orig_tempdir
        util.try_clean_dir(self.base_dir, remove=True)

    def test_redirects_tmpdir_and_unset_home_and_restores_on_clean(self):

        scratch_dir = self.base_dir.joinpath("scratch")
        scratch_dir.mkdir()

        os.environ["TMPDIR"] = str(self.base_dir)
        os.environ.pop("HOME", None)
        tempfile.gettempdir()  # populate tempfile.tempdir cache first

        rt = runtime.TracRuntime(cfg.RuntimeConfig(), scratch_dir=scratch_dir, dev_mode=False)

        old_umask = os.umask(0o007) if not util.is_windows() else None
        try:
            rt._prepare_scratch_dir()
        finally:
            if old_umask is not None:
                os.umask(old_umask)

        expected_tmp = scratch_dir.joinpath(".tmp").resolve()
        self.assertTrue(expected_tmp.is_dir())
        if not util.is_windows():
            self.assertEqual(0o770, stat.S_IMODE(expected_tmp.stat().st_mode) & 0o777)

        self.assertEqual(str(expected_tmp), os.environ.get("TMPDIR"))
        self.assertEqual(str(expected_tmp), os.environ.get("HOME"))
        self.assertEqual(expected_tmp, pathlib.Path(tempfile.gettempdir()).resolve())

        rt._clean_scratch_dir()

        self.assertEqual(str(self.base_dir), os.environ.get("TMPDIR"))
        self.assertIsNone(os.environ.get("HOME"))
        self.assertIsNone(tempfile.tempdir)
        self.assertFalse(expected_tmp.exists())

    @unittest.skipIf(util.is_windows() or (hasattr(os, "geteuid") and os.geteuid() == 0),
                     "POSIX unwritable directory test requires non-root POSIX")
    def test_redirects_unwritable_home(self):

        scratch_dir = self.base_dir.joinpath("scratch_ro_home")
        scratch_dir.mkdir()

        ro_home = self.base_dir.joinpath("ro_home")
        ro_home.mkdir()
        os.chmod(ro_home, 0o555)

        try:
            os.environ["HOME"] = str(ro_home)
            rt = runtime.TracRuntime(cfg.RuntimeConfig(), scratch_dir=scratch_dir, dev_mode=False)
            rt._prepare_scratch_dir()

            expected_tmp = scratch_dir.joinpath(".tmp").resolve()
            self.assertEqual(str(expected_tmp), os.environ.get("HOME"))

            rt._clean_scratch_dir()
            self.assertEqual(str(ro_home), os.environ.get("HOME"))
        finally:
            os.chmod(ro_home, 0o755)

    def test_preserves_writable_home(self):

        scratch_dir = self.base_dir.joinpath("scratch_rw_home")
        scratch_dir.mkdir()

        rw_home = self.base_dir.joinpath("rw_home")
        rw_home.mkdir()
        os.environ["HOME"] = str(rw_home)

        rt = runtime.TracRuntime(cfg.RuntimeConfig(), scratch_dir=scratch_dir, dev_mode=False)
        rt._prepare_scratch_dir()

        expected_tmp = scratch_dir.joinpath(".tmp").resolve()
        self.assertEqual(str(expected_tmp), os.environ.get("TMPDIR"))
        self.assertEqual(str(rw_home), os.environ.get("HOME"))

        rt._clean_scratch_dir()

    def test_dev_mode_does_not_redirect(self):

        scratch_dir = self.base_dir.joinpath("scratch_dev")
        scratch_dir.mkdir()

        orig_tmpdir = str(self.base_dir)
        os.environ["TMPDIR"] = orig_tmpdir
        os.environ.pop("HOME", None)

        rt = runtime.TracRuntime(cfg.RuntimeConfig(), scratch_dir=scratch_dir, dev_mode=True)
        rt._prepare_scratch_dir()

        self.assertFalse(scratch_dir.joinpath(".tmp").exists())
        self.assertEqual(orig_tmpdir, os.environ.get("TMPDIR"))
        self.assertIsNone(os.environ.get("HOME"))

    def test_non_empty_scratch_dir_fails_before_creating_tmp(self):

        scratch_dir = self.base_dir.joinpath("scratch_non_empty")
        scratch_dir.mkdir()
        scratch_dir.joinpath("existing.txt").write_text("occupied")

        orig_tmpdir = str(self.base_dir)
        os.environ["TMPDIR"] = orig_tmpdir

        rt = runtime.TracRuntime(cfg.RuntimeConfig(), scratch_dir=scratch_dir, dev_mode=False)

        with self.assertRaises(ex.EStartup):
            rt._prepare_scratch_dir()

        self.assertFalse(scratch_dir.joinpath(".tmp").exists())
        self.assertEqual(orig_tmpdir, os.environ.get("TMPDIR"))

    def test_start_failure_after_prepare_restores_env(self):

        scratch_dir = self.base_dir.joinpath("scratch_start_fail")
        scratch_dir.mkdir()

        orig_tmpdir = str(self.base_dir)
        os.environ["TMPDIR"] = orig_tmpdir
        os.environ.pop("HOME", None)

        with mock.patch.object(runtime._repos, "RepositoryManager", side_effect=ex.EStartup("boom")):
            with self.assertRaises(ex.EStartup):
                with runtime.TracRuntime(cfg.RuntimeConfig(), scratch_dir=scratch_dir, dev_mode=False):
                    pass

        self.assertEqual(orig_tmpdir, os.environ.get("TMPDIR"))
        self.assertIsNone(os.environ.get("HOME"))
        self.assertIsNone(tempfile.tempdir)


if __name__ == "__main__":
    unittest.main()
