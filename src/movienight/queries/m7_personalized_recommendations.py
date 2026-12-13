"""M7 - Display a user's personalized ALS recommendations.

Run:
  uv run --env-file .env python -m movienight.queries.m7_personalized_recommendations 1
"""
import argparse

from movienight.db import get_db
from movienight.utils import print_table


def complete_recommendation_items(db, user_id, items, limit=10):
    """Keep unseen ALS items and fill any remaining slots by popularity."""
    if not 1 <= limit <= 10:
        raise ValueError("limit must be between 1 and 10")

    rated_movie_ids = set(db.ratings.distinct("movieId", {"userId": user_id}))
    completed = []
    selected_ids = set()
    for item in items:
        movie_id = item["movieId"]
        if movie_id in rated_movie_ids or movie_id in selected_ids:
            continue
        retained = dict(item)
        if retained.get("recommendationSource") != "popularity_fallback":
            retained["recommendationSource"] = "als"
        completed.append(retained)
        selected_ids.add(movie_id)
        if len(completed) == limit:
            return completed

    excluded_ids = list(rated_movie_ids | selected_ids)
    candidates = db.gold_popularity_vs_rating.find(
        {"movieId": {"$nin": excluded_ids}},
        {
            "_id": 0,
            "movieId": 1,
            "title": 1,
            "year": 1,
            "avgRating": 1,
            "ratingCount": 1,
            "popularityRank": 1,
        },
    ).sort("popularityRank", 1).limit(limit - len(completed))

    for candidate in candidates:
        movie_id = candidate["movieId"]
        if movie_id in selected_ids:
            continue
        completed.append({
            "movieId": movie_id,
            "title": candidate.get("title") or f"Movie {movie_id}",
            "year": candidate.get("year"),
            "avgRating": candidate.get("avgRating"),
            "ratingCount": candidate.get("ratingCount"),
            "popularityRank": candidate.get("popularityRank"),
            "recommendationSource": "popularity_fallback",
        })
        selected_ids.add(movie_id)
        if len(completed) == limit:
            break
    return completed


def user_recommendations(user_id, limit=10):
    db = get_db()
    recommendation = db.recommendations.find_one(
        {"_id": user_id},
        {"items": 1, "generatedAt": 1, "modelVersion": 1},
    )
    stored_items = recommendation.get("items", []) if recommendation else []
    stored_items.sort(
        key=lambda item: item.get("predictedRating", 0),
        reverse=True,
    )
    items = complete_recommendation_items(db, user_id, stored_items, limit)
    if not items:
        return recommendation, []
    if recommendation is None:
        recommendation = {
            "modelVersion": "popularity fallback",
            "generatedAt": None,
        }

    movie_ids = [item["movieId"] for item in items]
    movies = {
        movie["_id"]: movie
        for movie in db.movies.find(
            {"_id": {"$in": movie_ids}},
            {"title": 1, "year": 1},
        )
    }

    rows = []
    for rank, item in enumerate(items, start=1):
        movie_id = item["movieId"]
        movie = movies.get(movie_id, {})
        rows.append({
            "rank": rank,
            "movieId": movie_id,
            "title": item.get("title") or movie.get("title") or f"Movie {movie_id}",
            "year": movie.get("year", ""),
            "score": item.get("predictedRating", item.get("avgRating")),
            "scoreType": (
                "ALS predicted rating"
                if item["recommendationSource"] == "als"
                else "Average rating"
            ),
            "recommendationSource": (
                "ALS" if item["recommendationSource"] == "als"
                else "Popularity fallback"
            ),
        })

    return recommendation, rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("user_id", type=int)
    parser.add_argument("--limit", type=int, choices=range(1, 11), default=10)
    args = parser.parse_args(argv)

    recommendation, rows = user_recommendations(args.user_id, args.limit)
    if not rows:
        print(f"No recommendations are available for user {args.user_id}.")
        return

    print(
        f"Recommendations for user {args.user_id} "
        f"(model: {recommendation.get('modelVersion', 'unknown')}, "
        f"generated: {recommendation.get('generatedAt') or 'not stored'})"
    )
    print_table(rows, [
        ("rank", lambda row: row["rank"]),
        ("movie ID", lambda row: row["movieId"]),
        ("title", lambda row: row["title"]),
        ("year", lambda row: row["year"]),
        ("score", lambda row: row["score"]),
        ("score type", lambda row: row["scoreType"]),
        ("source", lambda row: row["recommendationSource"]),
    ])


if __name__ == "__main__":
    main()