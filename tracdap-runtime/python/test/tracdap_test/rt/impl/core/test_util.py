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
import tempfile
import unittest

import tracdap.rt._impl.core.util as util  # noqa


class UtilCleanDirTest(unittest.TestCase):

    def setUp(self) -> None:
        self.base_dir = pathlib.Path(tempfile.mkdtemp(prefix="tracdap_test_util_"))

    def tearDown(self) -> None:
        util.try_clean_dir(self.base_dir, remove=True)

    def test_try_clean_dir_does_not_follow_dir_symlink(self):

        scratch_dir = self.base_dir.joinpath("scratch")
        scratch_dir.mkdir()

        nested_dir = scratch_dir.joinpath("nested")
        nested_dir.mkdir()
        nested_dir.joinpath("file.txt").write_text("temp")

        external_dir = self.base_dir.joinpath("external")
        external_dir.mkdir()
        external_file = external_dir.joinpath("keep.txt")
        external_file.write_text("must not be deleted")

        link_path = scratch_dir.joinpath("escape_link")
        try:
            os.symlink(external_dir, link_path, target_is_directory=True)
        except OSError as e:
            self.skipTest(f"Symlinks unavailable in this environment: {e}")

        result = util.try_clean_dir(scratch_dir, remove=True)

        self.assertTrue(result)
        self.assertFalse(scratch_dir.exists())
        self.assertTrue(external_dir.exists())
        self.assertTrue(external_file.exists())
        self.assertEqual("must not be deleted", external_file.read_text())

    def test_try_clean_dir_removes_broken_symlink(self):

        scratch_dir = self.base_dir.joinpath("scratch_broken")
        scratch_dir.mkdir()

        missing_target = self.base_dir.joinpath("does_not_exist")
        link_path = scratch_dir.joinpath("broken_link")
        try:
            os.symlink(missing_target, link_path, target_is_directory=True)
        except OSError as e:
            self.skipTest(f"Symlinks unavailable in this environment: {e}")

        result = util.try_clean_dir(scratch_dir, remove=True)

        self.assertTrue(result)
        self.assertFalse(scratch_dir.exists())


if __name__ == "__main__":
    unittest.main()
