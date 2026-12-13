"""
M6 - All movies rated by a user (aggregation + $lookup into movies).

  uv run python -m movienight.queries.m6_user_ratings 1 --sort rating --limit 15
"""
import argparse

from movienight.db import get_db
from movienight.utils import print_table

SORTS = {
    "recent": {"timestamp": -1, "movieId": 1},
    "oldest": {"timestamp": 1, "movieId": 1},
    "rating": {"rating": -1, "timestamp": -1},
}


def build_pipeline(user_id, sort="recent", min_rating=None, skip=0, limit=20):
    """$match -> $sort -> $skip/$limit THEN $lookup, so only one page of movies is joined."""
    match = {"userId": user_id}
    if min_rating is not None:
        match["rating"] = {"$gte": min_rating}
    return [
        {"$match": match},
        {"$sort": SORTS[sort]},
        {"$skip": skip},
        {"$limit": limit},
        {"$lookup": {"from": "movies", "localField": "movieId", "foreignField": "_id", "as": "movie"}},
        {"$unwind": "$movie"},
        {
            "$project": {
                "_id": 0,
                "movieId": 1,
                "rating": 1,
                "ratedAt": "$timestamp",
                "title": "$movie.title",
                "year": "$movie.year",
                "genres": "$movie.genres",
                "avgRating": "$movie.stats.avgRating",
                "ratingCount": "$movie.stats.ratingCount",
            }
        },
    ]


def user_ratings(user_id, sort="recent", min_rating=None, skip=0, limit=20):
    db = get_db()
    match = {"userId": user_id}
    if min_rating is not None:
        match["rating"] = {"$gte": min_rating}
    return {
        "userId": user_id,
        "total": db.ratings.count_documents(match),
        "items": list(db.ratings.aggregate(build_pipeline(user_id, sort, min_rating, skip, limit))),
    }


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("user_id", type=int)
    ap.add_argument("--sort", choices=SORTS, default="recent")
    ap.add_argument("--min-rating", type=float)
    ap.add_argument("--skip", type=int, default=0)
    ap.add_argument("--limit", type=int, default=20)
    a = ap.parse_args(argv)
    res = user_ratings(a.user_id, a.sort, a.min_rating, a.skip, a.limit)
    print(f"user {res['userId']}: {res['total']} ratings (showing {len(res['items'])})")
    print_table(res["items"], [
        ("id", lambda r: r["movieId"]),
        ("title", lambda r: r["title"]),
        ("year", lambda r: r.get("year", "")),
        ("my", lambda r: r["rating"]),
        ("avg", lambda r: r.get("avgRating")),
        ("rated on", lambda r: r["ratedAt"].date()),
        ("genres", lambda r: "|".join(r["genres"])),
    ])


if __name__ == "__main__":
    main()
