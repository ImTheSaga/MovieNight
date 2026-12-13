"""
M3 - Highest-rated movies with a minimum number of ratings.

  uv run python -m movienight.queries.m3_top_rated --min-ratings 1000
  uv run python -m movienight.queries.m3_top_rated --min-ratings 500 --genre Drama --from 1990
"""
import argparse

from movienight.db import get_db
from movienight.queries.m1_search import normalize_genres
from movienight.utils import print_table, stat


def build_top_rated(min_ratings=500, genre=None, year_from=None, year_to=None):
    """Returns (filter, sort_list). Shared with explain.py."""
    flt = {"stats.ratingCount": {"$gte": min_ratings}}
    if genre:
        flt["genres"] = normalize_genres([genre])[0]
    if year_from is not None or year_to is not None:
        rng = {}
        if year_from is not None:
            rng["$gte"] = year_from
        if year_to is not None:
            rng["$lte"] = year_to
        flt["year"] = rng
    return flt, [("stats.avgRating", -1), ("stats.ratingCount", -1)]


def top_rated(limit=20, skip=0, **kwargs):
    flt, sort = build_top_rated(**kwargs)
    proj = {"title": 1, "year": 1, "genres": 1, "stats": 1}
    return list(get_db().movies.find(flt, proj).sort(sort).skip(skip).limit(limit))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-ratings", type=int, default=500)
    ap.add_argument("--genre")
    ap.add_argument("--from", dest="year_from", type=int)
    ap.add_argument("--to", dest="year_to", type=int)
    ap.add_argument("--limit", type=int, default=20)
    a = ap.parse_args(argv)
    rows = top_rated(limit=a.limit, min_ratings=a.min_ratings, genre=a.genre,
                     year_from=a.year_from, year_to=a.year_to)
    print_table(rows, [
        ("#", lambda r: rows.index(r) + 1),
        ("id", lambda r: r["_id"]),
        ("title", lambda r: r["title"]),
        ("year", lambda r: r.get("year", "")),
        ("avg", lambda r: stat(r, "avgRating")),
        ("ratings", lambda r: stat(r, "ratingCount")),
    ])


if __name__ == "__main__":
    main()
