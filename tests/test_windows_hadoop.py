import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from movienight.spark.common import configure_windows_hadoop


class WindowsHadoopTests(unittest.TestCase):
    def test_project_setting_overrides_system_and_prepends_bin_once(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            bin_dir = Path(temp_dir) / "bin"
            bin_dir.mkdir()
            (bin_dir / "winutils.exe").touch()
            (bin_dir / "hadoop.dll").touch()
            with patch("movienight.spark.common.sys", SimpleNamespace(platform="win32")), patch.dict(
                os.environ,
                {"MOVIENIGHT_HADOOP_HOME": temp_dir, "HADOOP_HOME": "wrong", "PATH": "other"},
                clear=True,
            ):
                configure_windows_hadoop()
                configure_windows_hadoop()
                self.assertEqual(os.environ["HADOOP_HOME"], temp_dir)
                self.assertEqual(os.environ["PATH"].split(os.pathsep), [str(bin_dir), "other"])

    def test_missing_utilities_raise_before_changing_environment(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch("movienight.spark.common.sys", SimpleNamespace(platform="win32")), patch.dict(
                os.environ, {"MOVIENIGHT_HADOOP_HOME": temp_dir, "PATH": "other"}, clear=True
            ):
                with self.assertRaisesRegex(FileNotFoundError, "winutils.exe"):
                    configure_windows_hadoop()
                self.assertNotIn("HADOOP_HOME", os.environ)
                self.assertEqual(os.environ["PATH"], "other")

    def test_non_windows_environment_is_unchanged(self):
        with patch("movienight.spark.common.sys", SimpleNamespace(platform="linux")), patch.dict(
            os.environ, {"MOVIENIGHT_HADOOP_HOME": "missing", "PATH": "other"}, clear=True
        ):
            configure_windows_hadoop()
            self.assertNotIn("HADOOP_HOME", os.environ)
            self.assertEqual(os.environ["PATH"], "other")


if __name__ == "__main__":
    unittest.main()
