"""S6 - Evaluate ALS against a global-average baseline.

Run:
  uv run --env-file .env python -m movienight.spark.silver
  uv run --env-file .env python -m movienight.spark.s6_als_model_evaluation
  uv run --env-file .env python -m movienight.spark.s6_als_model_evaluation --recommend-user 1
  uv run --env-file .env python -m movienight.spark.s6_als_model_evaluation --load-model --recommend-user 1
  uv run --env-file .env python -m movienight.spark.s6_als_model_evaluation --load-model --recommend-all-users
"""
import argparse
from pathlib import Path

from pyspark.ml.recommendation import ALS, ALSModel
from pyspark.sql import Window, functions as F
from pymongo import ReplaceOne

from movienight.db import get_db
from movienight.queries.m7_personalized_recommendations import (
    complete_recommendation_items,
)
from movienight.spark.common import (
    get_spark,
    now_utc,
)
from movienight.spark.silver import read_silver_movies, read_silver_ratings
from movienight.utils import report_spark_write

RANK = 10
MAX_ITER = 5
REG_PARAM = 0.1
SEED = 42
CANDIDATES_PER_USER = 50
MODEL_VERSION = f"als-r{RANK}-i{MAX_ITER}-reg{REG_PARAM:g}-seed{SEED}"
MODEL_PATH = Path(__file__).resolve().parents[3] / "data" / "models" / MODEL_VERSION


def save_popularity_fallback(user_id):
    db = get_db()
    items = complete_recommendation_items(db, user_id, [])
    if not items:
        print(
            f"[S6] User {user_id} has no ALS factors and no popularity "
            "fallback candidates are available."
        )
        return
    db.recommendations.replace_one(
        {"_id": user_id},
        {
            "_id": user_id,
            "items": items,
            "generatedAt": now_utc(),
            "modelVersion": "popularity-fallback",
        },
        upsert=True,
    )
    report_spark_write("MongoDB: recommendations", 1)
    print(
        f"[S6] User {user_id} has no ALS factors; saved "
        f"{len(items)} popularity fallback recommendation(s)."
    )


def save_user_recommendations(spark, model, ratings, user_id):
    user_subset = (
        model.userFactors
        .select(F.col("id").alias("userId"))
        .filter(F.col("userId") == user_id)
    )
    if not user_subset.limit(1).count():
        save_popularity_fallback(user_id)
        return

    item_count = model.itemFactors.count()
    if item_count == 0:
        save_popularity_fallback(user_id)
        return

    recommended = (
        model.recommendForUserSubset(user_subset, item_count)
        .select(F.explode("recommendations").alias("rec"))
        .select(
            F.col("rec.movieId").alias("movieId"),
            F.col("rec.rating").alias("predictedRating"),
        )
        .filter(
            F.col("predictedRating").isNotNull()
            & ~F.isnan("predictedRating")
        )
    )

    seen = (
        ratings
        .filter(F.col("userId") == user_id)
        .select("movieId")
        .distinct()
    )
    movie_details = read_silver_movies(spark).select("movieId", "title")

    rows = (
        recommended
        .join(seen, "movieId", "left_anti")
        .join(F.broadcast(movie_details), "movieId", "left")
        .orderBy(F.desc("predictedRating"), F.asc("movieId"))
        .limit(10)
        .collect()
    )

    items = [
        {
            "movieId": int(row["movieId"]),
            "title": row["title"] or f"Movie {row['movieId']}",
            "predictedRating": float(row["predictedRating"]),
            "recommendationSource": "als",
        }
        for row in rows
    ]

    db = get_db()
    items = complete_recommendation_items(db, user_id, items)
    db.recommendations.replace_one(
        {"_id": user_id},
        {
            "_id": user_id,
            "items": items,
            "generatedAt": now_utc(),
            "modelVersion": MODEL_VERSION,
        },
        upsert=True,
    )
    report_spark_write("MongoDB: recommendations", 1)
    print(f"[S6] Saved {len(items)} recommendation(s) for user {user_id}.")


def load_ratings(spark):
    return (
        read_silver_ratings(spark)
        .select("userId", "movieId", "rating")
        .filter(
            F.col("userId").isNotNull()
            & F.col("movieId").isNotNull()
            & F.col("rating").between(0.5, 5.0)
        )
    )


def save_all_user_recommendations(spark, model, ratings):
    recommended = (
        model.recommendForAllUsers(CANDIDATES_PER_USER)
        .select("userId", F.explode("recommendations").alias("rec"))
        .select(
            "userId",
            F.col("rec.movieId").alias("movieId"),
            F.col("rec.rating").alias("predictedRating"),
        )
        .filter(
            F.col("predictedRating").isNotNull()
            & ~F.isnan("predictedRating")
        )
    )
    seen = ratings.select("userId", "movieId")
    movie_details = read_silver_movies(spark).select("movieId", "title")
    rank_window = Window.partitionBy("userId").orderBy(
        F.desc("predictedRating"), F.asc("movieId")
    )

    top_unseen = (
        recommended
        .join(seen, ["userId", "movieId"], "left_anti")
        .join(F.broadcast(movie_details), "movieId", "left")
        .withColumn(
            "title",
            F.coalesce(
                F.col("title"),
                F.concat(F.lit("Movie "), F.col("movieId").cast("string")),
            ),
        )
        .withColumn("recommendationSource", F.lit("als"))
        .withColumn("rank", F.row_number().over(rank_window))
        .filter(F.col("rank") <= 10)
    )
    docs = (
        top_unseen
        .groupBy("userId")
        .agg(
            F.sort_array(
                F.collect_list(
                    F.struct(
                        F.col("rank").alias("rank"),
                        F.struct(
                            F.col("movieId").alias("movieId"),
                            F.col("title").alias("title"),
                            F.col("predictedRating").alias("predictedRating"),
                            F.col("recommendationSource").alias("recommendationSource"),
                        ).alias("item"),
                    )
                )
            ).alias("rankedItems")
        )
        .select(
            F.col("userId").alias("_id"),
            F.transform(
                F.col("rankedItems"), lambda ranked_item: ranked_item["item"]
            ).alias("items"),
        )
        .withColumn("generatedAt", F.current_timestamp())
        .withColumn("modelVersion", F.lit(MODEL_VERSION))
    )

    collection = get_db().recommendations
    db = get_db()
    operations = []
    user_count = 0
    underfilled_count = 0
    fallback_user_count = 0
    fallback_item_count = 0
    for row in docs.toLocalIterator():
        doc = row.asDict(recursive=True)
        original_count = len(doc["items"])
        if original_count < 10:
            doc["items"] = complete_recommendation_items(
                db,
                int(doc["_id"]),
                doc["items"],
            )
            if len(doc["items"]) > original_count:
                fallback_user_count += 1
                fallback_item_count += len(doc["items"]) - original_count
        if len(doc["items"]) < 10:
            underfilled_count += 1
        operations.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if len(operations) == 500:
            collection.bulk_write(operations, ordered=False)
            user_count += len(operations)
            operations.clear()

    if operations:
        collection.bulk_write(operations, ordered=False)
        user_count += len(operations)

    missing_users = db.users.aggregate([
        {
            "$lookup": {
                "from": "recommendations",
                "localField": "_id",
                "foreignField": "_id",
                "as": "recommendation",
            }
        },
        {"$match": {"recommendation.0": {"$exists": False}}},
        {"$project": {"_id": 1}},
    ])
    missing_user_count = 0
    for row in missing_users:
        user_id = int(row["_id"])
        items = complete_recommendation_items(db, user_id, [])
        if not items:
            underfilled_count += 1
            continue
        operations.append(ReplaceOne(
            {"_id": user_id},
            {
                "_id": user_id,
                "items": items,
                "generatedAt": now_utc(),
                "modelVersion": "popularity-fallback",
            },
            upsert=True,
        ))
        missing_user_count += 1
        fallback_user_count += 1
        fallback_item_count += len(items)
        if len(items) < 10:
            underfilled_count += 1
        if len(operations) == 500:
            collection.bulk_write(operations, ordered=False)
            user_count += len(operations)
            operations.clear()

    if operations:
        collection.bulk_write(operations, ordered=False)
        user_count += len(operations)

    report_spark_write("MongoDB: recommendations", user_count)
    print(f"[S6] Saved recommendations for {user_count} user(s).")
    if fallback_user_count:
        print(
            f"[S6] Filled {fallback_item_count} recommendation slot(s) with "
            f"popularity fallback for {fallback_user_count} user(s)."
        )
    if missing_user_count:
        print(
            f"[S6] Saved popularity fallback lists for "
            f"{missing_user_count} user(s) without ALS recommendations."
        )
    if underfilled_count:
        print(
            f"[S6] {underfilled_count} user(s) still have fewer than 10 unseen "
            "recommendations after popularity fallback."
        )


def run(spark, recommend_user=None, load_model=False, recommend_all_users=False):
    if load_model:
        if (recommend_user is None) == (not recommend_all_users):
            raise ValueError(
                "--load-model requires exactly one of --recommend-user or "
                "--recommend-all-users."
            )
        if not MODEL_PATH.exists():
            raise FileNotFoundError(
                f"Saved ALS model not found at {MODEL_PATH}. "
                "Run S6 once without --load-model to train and save it."
            )
        model = ALSModel.load(MODEL_PATH.as_uri())
        print(f"[S6] Loaded ALS model from {MODEL_PATH}")
        ratings = load_ratings(spark)
        if recommend_all_users:
            save_all_user_recommendations(spark, model, ratings)
        else:
            save_user_recommendations(spark, model, ratings, recommend_user)
        return

    ratings = load_ratings(spark)

    train, test = ratings.randomSplit([0.8, 0.2], seed=SEED)
    training_mean = train.agg(F.avg("rating").alias("meanRating")).first()["meanRating"]
    if training_mean is None:
        raise ValueError("No training ratings were available for ALS.")

    model = ALS(
        userCol="userId",
        itemCol="movieId",
        ratingCol="rating",
        rank=RANK,
        maxIter=MAX_ITER,
        regParam=REG_PARAM,
        seed=SEED,
        nonnegative=True,
        coldStartStrategy="drop",
    ).fit(train)

    MODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
    model.write().overwrite().save(MODEL_PATH.as_uri())
    print(f"[S6] Saved ALS model to {MODEL_PATH}")

    predictions = model.transform(test).filter(
        F.col("prediction").isNotNull() & ~F.isnan("prediction")
    )
    metrics = predictions.agg(
        F.count("*").alias("validationCount"),
        F.sqrt(
            F.avg(F.pow(F.col("rating") - F.col("prediction"), 2))
        ).alias("alsRmse"),
        F.sqrt(
            F.avg(F.pow(F.col("rating") - F.lit(training_mean), 2))
        ).alias("baselineRmse"),
    ).first()

    if metrics["validationCount"] == 0:
        raise ValueError("ALS produced no validation predictions to evaluate.")

    als_rmse = float(metrics["alsRmse"])
    baseline_rmse = float(metrics["baselineRmse"])
    als_is_better = als_rmse < baseline_rmse

    print(f"[S6] Validation ratings scored: {metrics['validationCount']}")
    print(f"[S6] ALS RMSE: {als_rmse:.4f}")
    print(f"[S6] Global-average baseline RMSE: {baseline_rmse:.4f}")
    print(f"[S6] ALS improves on baseline: {als_is_better}")

    get_db().gold_als_evaluation.delete_many({})
    get_db().gold_als_evaluation.insert_one({
        "model": "ALS",
        "rank": RANK,
        "maxIter": MAX_ITER,
        "regParam": REG_PARAM,
        "trainingMeanRating": float(training_mean),
        "alsRmse": als_rmse,
        "baselineRmse": baseline_rmse,
        "validationCount": int(metrics["validationCount"]),
        "alsBetterThanBaseline": als_is_better,
        "computedAt": now_utc(),
    })
    report_spark_write("MongoDB: gold_als_evaluation", 1)

    if recommend_user is not None:
        save_user_recommendations(spark, model, ratings, recommend_user)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    recommendations = parser.add_mutually_exclusive_group()
    recommendations.add_argument("--recommend-user", type=int)
    recommendations.add_argument("--recommend-all-users", action="store_true")
    parser.add_argument(
        "--load-model",
        action="store_true",
        help="Load the saved ALS model instead of training it.",
    )
    args = parser.parse_args()
    if args.load_model and args.recommend_user is None and not args.recommend_all_users:
        parser.error("--load-model requires --recommend-user or --recommend-all-users.")
    if args.recommend_all_users and not args.load_model:
        parser.error("--recommend-all-users requires --load-model.")

    spark = get_spark("S6-ALS-evaluation")
    try:
        run(spark, args.recommend_user, args.load_model, args.recommend_all_users)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()