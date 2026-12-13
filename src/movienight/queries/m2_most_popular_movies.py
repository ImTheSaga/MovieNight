"""M2 - Most popular movies, ranked by number of ratings.

Run:
  uv run --env-file .env python -m movienight.queries.m2_most_popular_movies --limit 20
"""
import argparse

from movienight.db import get_db
from movienight.utils import print_table, stat


def popular_movies(limit=20, skip=0):
    query = {"stats.ratingCount": {"$gt": 0}}
    projection = {"title": 1, "year": 1, "genres": 1, "stats": 1}

    return list(
        get_db().movies.find(query, projection)
        .sort("stats.ratingCount", -1)
        .skip(skip)
        .limit(limit)
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--skip", type=int, default=0)
    args = parser.parse_args(argv)

    rows = popular_movies(limit=args.limit, skip=args.skip)
    for rank, row in enumerate(rows, start=args.skip + 1):
        row["rank"] = rank

    print_table(rows, [
        ("rank", lambda row: row["rank"]),
        ("id", lambda row: row["_id"]),
        ("title", lambda row: row["title"]),
        ("year", lambda row: row.get("year", "")),
        ("genres", lambda row: ", ".join(row.get("genres") or [])),
        ("ratings", lambda row: stat(row, "ratingCount")),
    ])


if __name__ == "__main__":
    main()