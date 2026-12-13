import unittest
from unittest.mock import MagicMock, patch

from movienight.queries.m7_personalized_recommendations import (
    complete_recommendation_items,
    user_recommendations,
)


class Cursor(list):
    def sort(self, key, direction):
        super().sort(key=lambda row: row[key], reverse=direction < 0)
        return self

    def limit(self, count):
        return Cursor(self[:count])


class RecommendationFallbackTests(unittest.TestCase):
    def make_db(self, *, rated=(), candidates=(), recommendation=None):
        db = MagicMock()
        db.ratings.distinct.return_value = list(rated)
        db.recommendations.find_one.return_value = recommendation
        db.gold_popularity_vs_rating.find.side_effect = (
            lambda query, *args, **kwargs: Cursor(
                candidate for candidate in candidates
                if candidate["movieId"] not in query["movieId"]["$nin"]
            )
        )
        db.movies.find.return_value = []
        return db

    def test_partial_als_list_is_filled_with_unseen_popular_movies(self):
        db = self.make_db(
            rated=(1,),
            candidates=[
                {"movieId": 1, "title": "Already rated", "avgRating": 4.8,
                 "ratingCount": 1000, "popularityRank": 1},
                {"movieId": 2, "title": "Popular 2", "avgRating": 4.5,
                 "ratingCount": 900, "popularityRank": 2},
                {"movieId": 3, "title": "Popular 3", "avgRating": 4.4,
                 "ratingCount": 800, "popularityRank": 3},
            ],
        )

        items = complete_recommendation_items(
            db, 42, [{"movieId": 99, "predictedRating": 5.2}], limit=3
        )

        self.assertEqual([item["movieId"] for item in items], [99, 2, 3])
        self.assertEqual(items[0]["recommendationSource"], "als")
        self.assertTrue(all(
            item["recommendationSource"] == "popularity_fallback"
            for item in items[1:]
        ))
        self.assertNotIn(1, [item["movieId"] for item in items])
        db.gold_popularity_vs_rating.find.assert_called_once()
        filter_query = db.gold_popularity_vs_rating.find.call_args.args[0]
        self.assertEqual(set(filter_query["movieId"]["$nin"]), {1, 99})

    def test_user_without_als_document_gets_popularity_fallback(self):
        candidates = [
            {"movieId": movie_id, "title": f"Movie {movie_id}",
             "avgRating": 4.0, "ratingCount": 100, "popularityRank": movie_id}
            for movie_id in range(1, 11)
        ]
        db = self.make_db(candidates=candidates)

        with patch(
            "movienight.queries.m7_personalized_recommendations.get_db",
            return_value=db,
        ):
            recommendation, rows = user_recommendations(999, limit=10)

        self.assertEqual(len(rows), 10)
        self.assertEqual(recommendation["modelVersion"], "popularity fallback")
        self.assertTrue(all(row["scoreType"] == "Average rating" for row in rows))
        self.assertTrue(all(
            row["recommendationSource"] == "Popularity fallback" for row in rows
        ))

    def test_existing_fallback_items_keep_their_source(self):
        db = self.make_db(candidates=[])

        items = complete_recommendation_items(
            db,
            42,
            [{
                "movieId": 20,
                "avgRating": 4.2,
                "ratingCount": 500,
                "popularityRank": 5,
                "recommendationSource": "popularity_fallback",
            }],
            limit=1,
        )

        self.assertEqual(items[0]["recommendationSource"], "popularity_fallback")
        db.gold_popularity_vs_rating.find.assert_not_called()

    def test_empty_popularity_catalogue_leaves_list_short(self):
        db = self.make_db(candidates=[])

        items = complete_recommendation_items(db, 42, [], limit=10)

        self.assertEqual(items, [])

    def test_limit_cannot_exceed_recommendation_schema_maximum(self):
        db = self.make_db()

        with self.assertRaisesRegex(ValueError, "between 1 and 10"):
            complete_recommendation_items(db, 42, [], limit=11)


if __name__ == "__main__":
    unittest.main()
