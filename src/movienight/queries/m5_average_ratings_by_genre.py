"""M5 - Average rating by genre.

Run:
  uv run --env-file .env python -m movienight.queries.m5_average_ratings_by_genre
"""
import argparse

from movienight.db import get_db
from movienight.utils import print_table


def build_pipeline():
    return [
        {
            "$match": {
                "stats.ratingCount": {"$gt": 0},
                "stats.avgRating": {"$type": "number"},
            }
        },
        {"$unwind": "$genres"},
        {"$match": {"genres": {"$ne": "(no genres listed)"}}},
        {
            "$group": {
                "_id": "$genres",
                "weightedRatingTotal": {
                    "$sum": {
                        "$multiply": ["$stats.avgRating", "$stats.ratingCount"]
                    }
                },
                "totalRatings": {"$sum": "$stats.ratingCount"},
                "movieCount": {"$sum": 1},
            }
        },
        {
            "$project": {
                "_id": 0,
                "genre": "$_id",
                "avgRating": {
                    "$round": [
                        {"$divide": ["$weightedRatingTotal", "$totalRatings"]},
                        3,
                    ]
                },
                "totalRatings": 1,
                "movieCount": 1,
            }
        },
        {"$sort": {"avgRating": -1, "totalRatings": -1}},
    ]


def average_ratings_by_genre():
    return list(get_db().movies.aggregate(build_pipeline()))


def main(argv=None):
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    rows = average_ratings_by_genre()

    print_table(rows, [
        ("genre", lambda row: row["genre"]),
        ("average rating", lambda row: row["avgRating"]),
        ("total ratings", lambda row: row["totalRatings"]),
        ("movies", lambda row: row["movieCount"]),
    ])


if __name__ == "__main__":
    main()