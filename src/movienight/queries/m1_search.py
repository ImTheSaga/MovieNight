"""
M1 - Search movies by title and filter by genre / year / min ratings (combinable).

  uv run python -m movienight.queries.m1_search --title matrix --genre Sci-Fi --from 1990 --to 2005
  uv run python -m movienight.queries.m1_search --title "toy sto" --prefix
  uv run python -m movienight.queries.m1_search --title '"toy story"'        # exact phrase
  uv run python -m movienight.queries.m1_search --genre Comedy --genre Romance --year 1995 --sort rating
  uv run python -m movienight.queries.m1_search --title matrix --facets       # page + genre/decade counts
"""
import argparse
import re

from movienight.db import get_db
from movienight.utils import print_table, stat

GENRES = [
    "Action", "Adventure", "Animation", "Children", "Comedy", "Crime", "Documentary", "Drama",
    "Fantasy", "Film-Noir", "Horror", "IMAX", "Musical", "Mystery", "Romance", "Sci-Fi",
    "Thriller", "War", "Western", "(no genres listed)",
]
_GENRE_LOOKUP = {g.lower(): g for g in GENRES}
SORTS = ("relevance", "rating", "popularity", "year", "title")


def normalize_genres(genres):
    out = []
    for g in genres or []:
        key = g.strip().lower()
        if key not in _GENRE_LOOKUP:
            raise ValueError(f"Unknown genre {g!r}. Valid: {', '.join(GENRES)}")
        out.append(_GENRE_LOOKUP[key])
    return out


def build_search(title=None, genres=None, any_genre=False, year=None, year_from=None,
                 year_to=None, min_ratings=0, sort="relevance", prefix=False):
    """Returns (filter, projection, sort_list). Shared with explain.py."""
    if sort not in SORTS:
        raise ValueError(f"sort must be one of {SORTS}")
    flt, projection = {}, {"title": 1, "year": 1, "genres": 1, "stats": 1}
    use_text = bool(title) and not prefix

    if title:
        if prefix:
            flt["titleLower"] = {"$regex": "^" + re.escape(title.strip().lower())}
        else:
            flt["$text"] = {"$search": title}
            projection["score"] = {"$meta": "textScore"} # type: ignore

    g = normalize_genres(genres)
    if g:
        flt["genres"] = {"$in": g} if any_genre else {"$all": g}

    if year is not None:
        flt["year"] = year
    elif year_from is not None or year_to is not None:
        rng = {}
        if year_from is not None:
            rng["$gte"] = year_from
        if year_to is not None:
            rng["$lte"] = year_to
        flt["year"] = rng

    if min_ratings:
        flt["stats.ratingCount"] = {"$gte": min_ratings}

    sorts = {
        "relevance": ([("score", {"$meta": "textScore"})] if use_text else []) + [("stats.ratingCount", -1)],
        "rating": [("stats.avgRating", -1), ("stats.ratingCount", -1)],
        "popularity": [("stats.ratingCount", -1)],
        "year": [("year", -1), ("stats.ratingCount", -1)],
        "title": [("titleLower", 1)],
    }
    return flt, projection, sorts[sort]


def search_movies(limit=20, skip=0, **kwargs):
    flt, projection, sort = build_search(**kwargs)
    return list(get_db().movies.find(flt, projection).sort(sort).skip(skip).limit(limit))


def build_facet_pipeline(limit=20, skip=0, **kwargs):
    """Returns one aggregation that returns the result page plus genre/decade counts ($facet)."""
    flt, projection, sort = build_search(**kwargs)
    display = {key: value for key, value in projection.items() if key != "score"}
    return [
        {"$match": flt},
        {
            "$facet": {
                "results": [
                    {"$sort": dict(sort)},
                    {"$skip": skip},
                    {"$limit": limit},
                    {"$project": display},
                ],
                "genres": [
                    {"$unwind": "$genres"},
                    {"$group": {"_id": "$genres", "count": {"$sum": 1}}},
                    {"$sort": {"count": -1, "_id": 1}},
                    {"$limit": 6},
                ],
                "decades": [
                    {"$match": {"year": {"$ne": None}}},
                    {
                        "$group": {
                            "_id": {
                                "$toInt": {
                                    "$multiply": [
                                        {"$floor": {"$divide": ["$year", 10]}},
                                        10,
                                    ]
                                }
                            },
                            "count": {"$sum": 1},
                        }
                    },
                    {"$sort": {"_id": 1}},
                ],
            }
        },
    ]


def search_facets(limit=20, skip=0, **kwargs):
    """M1 with a single-pass $facet: the requested page and the facet counts it belongs to."""
    pipeline = build_facet_pipeline(limit=limit, skip=skip, **kwargs)
    result = list(get_db().movies.aggregate(pipeline))
    return result[0] if result else {"results": [], "genres": [], "decades": []}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--title")
    ap.add_argument("--prefix", action="store_true", help="title starts-with search instead of word search")
    ap.add_argument("--genre", action="append", help="repeat for several genres")
    ap.add_argument("--any-genre", action="store_true", help="match ANY genre (default: ALL)")
    ap.add_argument("--year", type=int)
    ap.add_argument("--from", dest="year_from", type=int)
    ap.add_argument("--to", dest="year_to", type=int)
    ap.add_argument("--min-ratings", type=int, default=0)
    ap.add_argument("--sort", choices=SORTS, default="relevance")
    ap.add_argument("--limit", type=int, default=20)
    ap.add_argument("--skip", type=int, default=0)
    ap.add_argument("--facets", action="store_true", help="also show genre and decade counts ($facet)")
    a = ap.parse_args(argv)

    kwargs = dict(
        title=a.title, genres=a.genre, any_genre=a.any_genre,
        year=a.year, year_from=a.year_from, year_to=a.year_to, min_ratings=a.min_ratings,
        sort=a.sort, prefix=a.prefix,
    )
    faceted = search_facets(limit=a.limit, skip=a.skip, **kwargs) if a.facets else None
    rows = faceted["results"] if faceted else search_movies(limit=a.limit, skip=a.skip, **kwargs)
    print_table(rows, [
        ("id", lambda r: r["_id"]),
        ("title", lambda r: r["title"]),
        ("year", lambda r: r.get("year", "")),
        ("genres", lambda r: "|".join(r["genres"])),
        ("avg", lambda r: stat(r, "avgRating")),
        ("ratings", lambda r: stat(r, "ratingCount")),
    ])
    if faceted:
        print("\nGenres :", ", ".join(f"{g['_id']} ({g['count']})" for g in faceted["genres"]) or "none")
        print("Decades:", ", ".join(f"{d['_id']}s ({d['count']})" for d in faceted["decades"]) or "none")


if __name__ == "__main__":
    main()
