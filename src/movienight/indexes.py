"""All indexes. Idempotent: run again any time (python -m movienight.indexes)."""
import time

from pymongo import ASCENDING as ASC, DESCENDING as DESC, IndexModel

from movienight.db import get_db

INDEXES = {
    "movies": [
        # default_language="none": no stemming / stop-word removal, so "The Who" or "It" still match
        IndexModel([("title", "text")], name="title_text", default_language="none"),
        IndexModel([("titleLower", ASC)], name="titleLower_1"),          # prefix search
        IndexModel([("genres", ASC), ("year", ASC)], name="genres_year"),  # M1 genre + year
        IndexModel([("year", ASC)], name="year_1"),
        IndexModel([("stats.ratingCount", DESC)], name="count_desc"),
        # M3: sort by avg desc, range on count (all in the index)
        IndexModel([("stats.avgRating", DESC), ("stats.ratingCount", DESC)], name="avg_count"),
        IndexModel(
            [("genres", ASC), ("stats.avgRating", DESC), ("stats.ratingCount", DESC)],
            name="genres_avg_count",
        ),
    ],
    "ratings": [
        # M6 (userId prefix) + integrity: a user rates a movie only once
        IndexModel([("userId", ASC), ("movieId", ASC)], name="user_movie_unique", unique=True),
        IndexModel([("movieId", ASC)], name="movieId_1"),                 # stats rebuilds, Student 2's M2/M4
    ],
    "tags": [
        IndexModel([("movieId", ASC)], name="movieId_1"),
        IndexModel([("tag", ASC)], name="tag_1"),
    ],
    "users": [],
    "watchlists": [
        IndexModel([("userId", ASC), ("movieId", ASC)], name="user_movie_unique", unique=True),
        IndexModel([("userId", ASC), ("status", ASC), ("addedAt", DESC)], name="user_status_added"),
        IndexModel([("userId", ASC), ("addedAt", DESC)], name="user_added"),
    ],
    "recommendations": [IndexModel([("generatedAt", DESC)], name="generatedAt_desc")],
    # ---- gold ----
    "gold_popularity_vs_rating": [
        IndexModel([("movieId", ASC)], name="movieId_unique", unique=True),
        IndexModel([("popularityRank", ASC)], name="popRank"),
        IndexModel([("ratingRank", ASC)], name="ratingRank", sparse=True),
        IndexModel([("popularityDecile", ASC)], name="decile"),
    ],
    "gold_popularity_summary": [IndexModel([("kind", ASC)], name="kind_1")],
    "gold_top10_by_genre": [
        IndexModel([("genre", ASC), ("rank", ASC)], name="genre_rank_unique", unique=True)
    ],
    "gold_tag_frequency": [
        IndexModel([("tag", ASC)], name="tag_unique", unique=True),
        IndexModel([("rank", ASC)], name="rank_1"),
    ],
    "gold_tag_by_genre": [
        IndexModel([("genre", ASC), ("tag", ASC)], name="genre_tag_unique", unique=True),
        IndexModel([("genre", ASC), ("rank", ASC)], name="genre_rank"),
    ],
    # Student 2's gold collections
    "gold_genre_stats": [IndexModel([("genre", ASC)], name="genre_unique", unique=True)],
    "gold_decade_trends": [
        IndexModel([("genre", ASC), ("decade", ASC)], name="genre_decade_unique", unique=True)
    ],
    "gold_als_evaluation": [],
}


def create_all(only=None):
    db = get_db()
    for coll, models in INDEXES.items():
        if only and coll not in only:
            continue
        if not models:
            continue
        t = time.perf_counter()
        print(f"[indexes] {coll}: building {len(models)} index(es)...", flush=True)
        db[coll].create_indexes(models)
        print(f"[indexes] {coll}: done in {time.perf_counter() - t:.1f}s")


if __name__ == "__main__":
    create_all()
