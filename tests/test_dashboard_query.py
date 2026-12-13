import io
import json
import os
import time
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from movienight.dashboard.server import JobManager
from movienight.utils import QUERY_TABLE_ENV, QUERY_TABLE_PREFIX, print_table


class DashboardQueryTests(unittest.TestCase):
    def test_table_output_preserves_values_and_empty_results(self):
        columns = [("title", lambda row: row["title"])]
        for rows in ([{"title": "Amélie  " + "x" * 60}], []):
            with self.subTest(rows=rows), patch.dict(os.environ, {QUERY_TABLE_ENV: "1"}):
                output = io.StringIO()
                with redirect_stdout(output):
                    print_table(rows, columns)
                line = output.getvalue().strip()
                self.assertTrue(line.startswith(QUERY_TABLE_PREFIX))
                table = json.loads(line[len(QUERY_TABLE_PREFIX):])
                self.assertEqual(table["columns"], ["title"])
                self.assertEqual(table["rows"], [[row["title"]] for row in rows])

    def test_normal_cli_format_is_unchanged(self):
        with patch.dict(os.environ, {}, clear=True), redirect_stdout(io.StringIO()) as output:
            print_table([{"title": "A movie"}], [("title", lambda row: row["title"])])
        self.assertEqual(output.getvalue(), "title  \n-------\nA movie\n")

    def test_query_job_collects_table_and_keeps_message(self):
        payload = {"columns": ["title"], "rows": [["A  movie"]]}
        manager = JobManager()
        with patch("movienight.dashboard.server.subprocess.Popen") as popen:
            process = popen.return_value
            process.stdout = iter(["Query summary\n", QUERY_TABLE_PREFIX + json.dumps(payload) + "\n"])
            process.wait.return_value = 0
            started = manager.start("query", "m2", {})
            job = self.wait_for_job(manager, started["id"])
            self.assertEqual(job["status"], "succeeded")
            self.assertEqual(job["table"], payload)
            self.assertEqual(job["logs"], ["Query summary"])
            self.assertEqual(popen.call_args.kwargs["env"][QUERY_TABLE_ENV], "1")

    def test_invalid_query_table_is_reported_as_failure(self):
        manager = JobManager()
        with patch("movienight.dashboard.server.subprocess.Popen") as popen:
            process = popen.return_value
            process.stdout = iter([QUERY_TABLE_PREFIX + '{"columns":["x"],"rows":[[]]}\n'])
            process.wait.return_value = 0
            started = manager.start("query", "m2", {})
            job = self.wait_for_job(manager, started["id"])
            self.assertEqual(job["status"], "failed")
            self.assertIn("Invalid query table output", job["logs"][0])

    def wait_for_job(self, manager, job_id):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            job = manager.get(job_id)
            if job["finishedAt"] is not None:
                return job
            time.sleep(0.01)
        self.fail("Query job did not finish")


if __name__ == "__main__":
    unittest.main()
