"""M4 - Average rating and total rating count for one movie.

Run:
  uv run --env-file .env python -m movienight.queries.m4_movie_rating_statistics 1
"""
import argparse

from movienight.db import get_db
from movienight.utils import print_table


def build_pipeline(movie_id):
    return [
        {"$match": {"movieId": movie_id}},
        {
            "$group": {
                "_id": "$movieId",
                "ratingCount": {"$sum": 1},
                "avgRating": {"$avg": "$rating"},
            }
        },
        {
            "$lookup": {
                "from": "movies",
                "localField": "_id",
                "foreignField": "_id",
                "as": "movie",
            }
        },
        {"$unwind": {"path": "$movie", "preserveNullAndEmptyArrays": True}},
        {
            "$project": {
                "_id": 0,
                "movieId": "$_id",
                "title": "$movie.title",
                "year": "$movie.year",
                "ratingCount": 1,
                "avgRating": {"$round": ["$avgRating", 3]},
            }
        },
    ]


def movie_rating_stats(movie_id):
    return list(get_db().ratings.aggregate(build_pipeline(movie_id)))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("movie_id", type=int)
    args = parser.parse_args(argv)

    rows = movie_rating_stats(args.movie_id)
    if not rows:
        print(f"No ratings found for movie ID {args.movie_id}.")
        return

    print_table(rows, [
        ("movie ID", lambda row: row["movieId"]),
        ("title", lambda row: row.get("title", "")),
        ("year", lambda row: row.get("year", "")),
        ("average rating", lambda row: row["avgRating"]),
        ("total ratings", lambda row: row["ratingCount"]),
    ])


if __name__ == "__main__":
    main()