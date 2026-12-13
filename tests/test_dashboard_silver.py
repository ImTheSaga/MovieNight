import subprocess
import sys
import time
import unittest
from unittest.mock import MagicMock, patch

from movienight.dashboard.server import (
    JobManager,
    PROJECT_ROOT,
    _spark_display_logs,
    _spark_error_summary,
)
from movienight.spark.common import write_gold
from movienight.utils import SPARK_WRITE_ENV, SPARK_WRITE_PREFIX


class SilverDashboardJobTests(unittest.TestCase):
    def test_gold_count_is_reported_after_write_and_temporary_cache_is_released(self):
        frame = MagicMock()
        frame.is_cached = False
        frame.count.return_value = 19
        writer = frame.withColumn.return_value.write
        writer.format.return_value = writer
        writer.mode.return_value = writer
        writer.option.return_value = writer
        with (
            patch.dict("os.environ", {SPARK_WRITE_ENV: "1"}),
            patch("movienight.spark.common.get_db"),
            patch("movienight.spark.common.F.current_timestamp"),
            patch("movienight.spark.common.report_spark_write") as report,
        ):
            write_gold(frame, "gold_genre_stats")
        writer.save.assert_called_once_with()
        frame.cache.assert_called_once_with()
        frame.unpersist.assert_called_once_with()
        report.assert_called_once_with("MongoDB: gold_genre_stats", 19)

    def test_spark_job_collects_record_counts_and_keeps_logs(self):
        manager = JobManager()
        with patch("movienight.dashboard.server.subprocess.Popen") as popen:
            process = popen.return_value
            process.stdout = iter([
                SPARK_WRITE_PREFIX + '{"output":"MongoDB: gold_genre_stats","count":19}\n',
                "Analysis complete\n",
                SPARK_WRITE_PREFIX + '{"output":"Silver: movies","count":0}\n',
            ])
            process.wait.return_value = 0
            started = manager.start("spark", "s2", {})
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                job = manager.get(started["id"])
                if job["finishedAt"] is not None:
                    break
                time.sleep(0.01)
            else:
                self.fail("Spark job did not finish")

            self.assertEqual(job["status"], "succeeded")
            self.assertEqual(job["writes"], [
                {"output": "MongoDB: gold_genre_stats", "count": 19},
                {"output": "Silver: movies", "count": 0},
            ])
            self.assertEqual(job["logs"], ["Analysis complete"])
            self.assertEqual(popen.call_args.kwargs["env"][SPARK_WRITE_ENV], "1")

    def test_invalid_spark_count_fails_job(self):
        manager = JobManager()
        with patch("movienight.dashboard.server.subprocess.Popen") as popen:
            process = popen.return_value
            process.stdout = iter([
                SPARK_WRITE_PREFIX + '{"output":"MongoDB: test","count":-1}\n'
            ])
            process.wait.return_value = 0
            started = manager.start("spark", "s1", {})
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                job = manager.get(started["id"])
                if job["finishedAt"] is not None:
                    break
                time.sleep(0.01)
            else:
                self.fail("Spark job did not finish")

            self.assertEqual(job["status"], "failed")
            self.assertIn("Invalid Spark write count", job["errorSummary"])

    def test_spark_warning_lines_are_hidden_without_removing_output_or_errors(self):
        logs = [
            "WARNING: Using incubator modules: jdk.incubator.vector",
            "26/12/04 21:53:31 WARN Utils: Set SPARK_LOCAL_IP",
            "C:\\env\\pyspark.py:12: UserWarning: deprecated",
            "Result: warning count = 3",
            "26/12/04 21:53:33 ERROR Executor: Failed",
        ]
        self.assertEqual(_spark_display_logs(logs), logs[3:])

    def test_spark_startup_progress_and_cleanup_are_hidden_but_results_remain(self):
        logs = [
            ":: loading settings :: url = jar:file:/ivy.jar",
            "Ivy Default Cache set to: C:\\cache",
            "org.mongodb.spark#connector added as a dependency",
            ":: resolution report :: resolve 100ms",
            ":: modules in use:",
            "  org.mongodb#driver;1.0 from central in [default]",
            "  ---------------------------------",
            "  | conf | number | search |",
            "  | default | 5 | 1 |",
            ":: retrieving :: org.apache.spark#spark-submit-parent",
            "  0 artifacts copied, 5 already retrieved (0kB/3ms)",
            "Using Spark's default log4j profile: defaults",
            "netlib-blas: JNI_OnLoad: dlopen(libopenblas.dll) failed: LoadLibrary failed",
            '[Stage 2:> (0 + 4) / 4][Stage 3:> (0 + 1) / 25]',
            "+-------+-----+",
            "|genre  |count|",
            "+-------+-----+",
            "|Action |12   |",
            "+-------+-----+",
            "java.io.IOException: Failed to delete: C:\\Temp\\spark-123\\userFiles-456\\driver.jar",
            "\tat org.apache.spark.util.Utils.stop(Utils.scala:1)",
            "26/12/05 23:39:38 ERROR ShutdownHookManager: Exception while deleting Spark temp dir: C:\\Temp\\spark-123",
            "SUCCESS: The process with PID 123 (child process of PID 456) has been terminated.",
            "[S6] Saved 10 recommendations.",
        ]
        self.assertEqual(_spark_display_logs(logs), logs[14:19] + [logs[-1]])
        self.assertIn(logs[19], _spark_display_logs(logs, hide_cleanup=False))
        self.assertIn(logs[21], _spark_display_logs(logs, hide_cleanup=False))

    def test_other_errors_remain_visible(self):
        logs = [
            "java.io.IOException: Failed to delete: C:\\important\\data.jar",
            "\tat org.apache.spark.Example.run(Example.scala:1)",
            "ValueError: processing failed",
        ]
        self.assertEqual(_spark_display_logs(logs), logs)

    def test_spark_error_summary_preserves_specific_error_or_reports_exit(self):
        self.assertEqual(
            _spark_error_summary([
                "Traceback (most recent call last):",
                "ValueError: Invalid input",
                "Process exited with code 1.",
            ], 1),
            "ValueError: Invalid input",
        )
        self.assertEqual(
            _spark_error_summary(["Caused by: java.io.IOException: disk full"], 1),
            "Caused by: java.io.IOException: disk full",
        )
        self.assertEqual(
            _spark_error_summary(["Process exited with code 7."], 7),
            "Spark job failed (exit code 7). See full details below.",
        )
        self.assertEqual(
            _spark_error_summary(["Could not start job: executable missing"], -1),
            "Could not start job: executable missing",
        )

    def test_silver_job_uses_existing_runner_and_reports_outcome(self):
        for return_code, expected_status in ((0, "succeeded"), (1, "failed")):
            with self.subTest(return_code=return_code):
                manager = JobManager()
                with patch("movienight.dashboard.server.subprocess.Popen") as popen:
                    process = popen.return_value
                    process.stdout = iter(["WARNING: startup warning\n", "Silver output\n"])
                    process.wait.return_value = return_code

                    started = manager.start("spark", "silver", {})
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        job = manager.get(started["id"])
                        if job["finishedAt"] is not None:
                            break
                        time.sleep(0.01)
                    else:
                        self.fail("Silver job did not finish")

                    self.assertEqual(job["status"], expected_status)
                    self.assertEqual(job["returnCode"], return_code)
                    self.assertIn("Silver output", job["logs"])
                    self.assertIn("WARNING: startup warning", job["logs"])
                    self.assertEqual(job["displayLogs"][0], "Silver output")
                    if return_code:
                        self.assertIn("exit code 1", job["errorSummary"])
                    popen.assert_called_once()
                    args, kwargs = popen.call_args
                    self.assertEqual(
                        args[0], [sys.executable, "-m", "movienight.spark.silver"]
                    )
                    self.assertEqual(kwargs["cwd"], PROJECT_ROOT)
                    self.assertEqual(kwargs["stderr"], subprocess.STDOUT)


if __name__ == "__main__":
    unittest.main()
