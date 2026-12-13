import unittest
from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest


class Cursor(list):
    def sort(self, *args, **kwargs):
        return self

    def limit(self, *args, **kwargs):
        return self


class Collection:
    def __init__(self, name):
        self.name = name

    def estimated_document_count(self):
        return 1

    def find(self, *args, **kwargs):
        if self.name == "gold_popularity_vs_rating":
            return Cursor([{
                "movieId": 2,
                "title": "Popular fallback movie",
                "avgRating": 4.3,
                "ratingCount": 200,
                "popularityRank": 1,
            }])
        return Cursor()

    def find_one(self, query, *args, **kwargs):
        return None

    def distinct(self, *args, **kwargs):
        return []


class Database:
    def __getitem__(self, name):
        return Collection(name)

    def __getattr__(self, name):
        return Collection(name)


class DashboardLauncherTests(unittest.TestCase):
    def test_streamlit_launcher_renders_and_reruns(self):
        with (
            patch("movienight.db.get_db", return_value=Database()),
            patch(
                "movienight.queries.m7_personalized_recommendations.get_db",
                return_value=Database(),
            ),
        ):
            app_path = Path(__file__).resolve().parents[1] / "dashboard" / "streamlit_app.py"
            app = AppTest.from_file(str(app_path)).run(timeout=10)
            self.assertFalse(app.exception)
            self.assertEqual(app.title[0].value, "MovieNight analytics")
            app.number_input[0].set_value(2).run(timeout=10)
            self.assertFalse(app.exception)
            self.assertEqual(app.number_input[0].value, 2)
            self.assertEqual(len(app.dataframe), 1)
            self.assertEqual(
                app.dataframe[0].value["recommendationSource"].iloc[0],
                "Popularity fallback",
            )


if __name__ == "__main__":
    unittest.main()
