import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from movienight.explain import run_index_study


class IndexStudyTests(unittest.TestCase):
    def setUp(self):
        self.source = MagicMock()
        self.source.name = "source"
        self.target = MagicMock()
        self.collections = {name: MagicMock() for name in ("movies", "ratings")}
        self.destination = {name: MagicMock() for name in ("movies", "ratings")}
        self.source.__getitem__.side_effect = self.collections.__getitem__
        self.target.__getitem__.side_effect = self.destination.__getitem__
        self.source.client.__getitem__.return_value = self.target
        self.source.client.list_database_names.return_value = ["source"]
        self.source.users.find_one.return_value = {"_id": 1}
        for collection in self.collections.values():
            collection.estimated_document_count.return_value = 2
            collection.count_documents.return_value = 2
            collection.aggregate.return_value = []
        for collection in self.destination.values():
            collection.count_documents.return_value = 2
            collection.list_indexes.return_value = [{"name": "_id_"}]
        self.target.command.return_value = {
            "queryPlanner": {"winningPlan": {"stage": "COLLSCAN"}},
            "executionStats": {
                "nReturned": 1, "totalKeysExamined": 0,
                "totalDocsExamined": 2, "executionTimeMillis": 1,
            },
        }

    def test_runs_same_queries_without_hints_and_creates_only_selected_indexes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "plans.json"
            with patch("builtins.print"):
                result = run_index_study(self.source, path)
            raw = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(len(result["queries"]), 3)
        self.assertEqual(len(raw["queries"]), 3)
        calls = self.target.command.call_args_list
        self.assertEqual(len(calls), 6)
        for before, after in zip(calls[:3], calls[3:]):
            self.assertEqual(before.args[0], after.args[0])
            self.assertNotIn("hint", before.args[0]["explain"])
        for name, expected in (
            ("movies", {"genres_year", "avg_count"}),
            ("ratings", {"user_movie_unique"}),
        ):
            models = self.destination[name].create_indexes.call_args.args[0]
            self.assertEqual({model.document["name"] for model in models}, expected)
        self.source.client.drop_database.assert_not_called()
        for collection in self.collections.values():
            collection.drop_indexes.assert_not_called()

    def test_copy_count_mismatch_aborts_before_measuring(self):
        self.destination["ratings"].count_documents.return_value = 1
        with patch("builtins.print"), self.assertRaisesRegex(RuntimeError, "copy has 1"):
            run_index_study(self.source)
        self.target.command.assert_not_called()
        self.destination["movies"].create_indexes.assert_not_called()


if __name__ == "__main__":
    unittest.main()
