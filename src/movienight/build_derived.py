"""
Derived data built with MongoDB aggregation + $merge (run after load_data):
  * movies.stats  {ratingCount, avgRating}   (computed pattern)
  * users         one doc per userId
"""
import time

from movienight.db import get_db


def repair_movies(db):
    """Fix movies loaded by the old loader whose title became empty after removing the year."""
    res = db.movies.update_many(
        {"title": {"$in": ["", None]}},
        [{"$set": {"title": "$titleRaw", "titleLower": {"$toLower": "$titleRaw"}}}],
    )
    if res.modified_count:
        print(f"[derived] repaired {res.modified_count} movie title(s)")


def build_movie_stats(db):
    pipeline = [
        {"$group": {"_id": "$movieId", "ratingCount": {"$sum": 1}, "avgRating": {"$avg": "$rating"}}},
        {
            "$project": {
                "stats": {
                    "ratingCount": "$ratingCount",
                    "avgRating": {"$round": ["$avgRating", 3]},
                    "updatedAt": "$$NOW",
                }
            }
        },
        {"$merge": {"into": "movies", "on": "_id", "whenMatched": "merge", "whenNotMatched": "discard"}},
    ]
    list(db.ratings.aggregate(pipeline, allowDiskUse=True))


def build_users(db):
    pipeline = [
        {
            "$group": {
                "_id": "$userId",
                "ratingCount": {"$sum": 1},
                "avgRating": {"$avg": "$rating"},
                "firstRatingAt": {"$min": "$timestamp"},
                "lastRatingAt": {"$max": "$timestamp"},
            }
        },
        {"$set": {"avgRating": {"$round": ["$avgRating", 3]}}},
        {"$merge": {"into": "users", "on": "_id", "whenMatched": "replace", "whenNotMatched": "insert"}},
    ]
    list(db.ratings.aggregate(pipeline, allowDiskUse=True))


def main():
    db = get_db()
    repair_movies(db)
    for name, fn in (("movies.stats", build_movie_stats), ("users", build_users)):
        t = time.perf_counter()
        print(f"[derived] building {name} ...", flush=True)
        fn(db)
        print(f"[derived] {name} done in {time.perf_counter() - t:.0f}s")
    print("movies with ratings:", db.movies.count_documents({"stats.ratingCount": {"$gt": 0}}))
    print("users:", db.users.estimated_document_count())


if __name__ == "__main__":
    main()