"""
S1 - Are the most popular movies also the highest-rated?

Outputs (MongoDB):
  gold_popularity_vs_rating  one row per movie: counts, avg, popularityRank/Decile, ratingRank
  gold_popularity_summary    decile stats + correlations + top-K overlap

Prepare Silver first:
  uv run --env-file .env python -m movienight.spark.silver
  uv run python -m movienight.spark.s1_popularity_vs_rating [--min-ratings 50]
"""
import argparse

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import Correlation
from pyspark.sql import functions as F

from movienight.config import MIN_RATINGS_TOPN
from movienight.db import get_db
from movienight.spark.common import get_spark, movies_df, now_utc, ratings_df, write_gold
from movienight.utils import report_spark_write

OVERLAP_KS = (10, 50, 100, 500)


def _correlations(df, scope):
    pearson = df.stat.corr("ratingCount", "avgRating")
    pearson_log = df.withColumn("logCount", F.log10("ratingCount")).stat.corr("logCount", "avgRating")
    vec = VectorAssembler(inputCols=["cnt", "avg"], outputCol="f").transform(
        df.select(F.col("ratingCount").cast("double").alias("cnt"), F.col("avgRating").cast("double").alias("avg"))
    )
    spearman = float(Correlation.corr(vec, "f", "spearman").head()[0].toArray()[0][1])
    return {
        "kind": "correlation", "scope": scope, "movies": df.count(),
        "pearson": round(pearson, 4), "pearsonLogCount": round(pearson_log, 4),
        "spearman": round(spearman, 4),
    }


def run(spark, min_ratings: int = MIN_RATINGS_TOPN):
    if isinstance(min_ratings, bool) or not isinstance(min_ratings, int) or min_ratings < 1:
        raise ValueError("min_ratings must be a positive integer.")

    # S1 is deliberately expressed in Spark SQL to satisfy the per-student SQL
    # requirement. Keep the input views narrow so the join and ranking stages
    # only carry columns used by this analysis.
    movies_df(spark).select("movieId", "title", "year").createOrReplaceTempView("s1_movies")
    ratings_df(spark).select("movieId", "rating").createOrReplaceTempView("s1_ratings")

    ranked = spark.sql(f"""
        WITH movie_stats AS (
            SELECT
                movieId,
                COUNT(*) AS ratingCount,
                ROUND(AVG(rating), 3) AS avgRating
            FROM s1_ratings
            GROUP BY movieId
        ),
        all_movies AS (
            SELECT
                s.movieId,
                m.title,
                m.year,
                s.ratingCount,
                s.avgRating,
                ROW_NUMBER() OVER (
                    ORDER BY s.ratingCount DESC, s.movieId ASC
                ) AS popularityRank,
                NTILE(10) OVER (
                    ORDER BY s.ratingCount DESC, s.movieId ASC
                ) AS popularityDecile
            FROM movie_stats AS s
            INNER JOIN s1_movies AS m ON s.movieId = m.movieId
        ),
        rated_movies AS (
            SELECT
                movieId,
                ROW_NUMBER() OVER (
                    ORDER BY avgRating DESC, ratingCount DESC, movieId ASC
                ) AS ratingRank
            FROM all_movies
            WHERE ratingCount >= {min_ratings}
        )
        SELECT
            m.movieId,
            m.title,
            m.year,
            m.ratingCount,
            m.avgRating,
            m.popularityRank,
            m.popularityDecile,
            r.ratingRank
        FROM all_movies AS m
        LEFT JOIN rated_movies AS r ON m.movieId = r.movieId
    """).cache()

    qualified = ranked.filter(F.col("ratingCount") >= min_ratings)
    detail = ranked
    write_gold(detail.select("movieId", "title", "year", "ratingCount", "avgRating",
                             "popularityRank", "popularityDecile", "ratingRank"),
               "gold_popularity_vs_rating")

    # ---- summary documents (small -> collected and inserted with pymongo) ----
    docs = []
    for r in (ranked.groupBy("popularityDecile").agg(
            F.count("*").alias("movies"),
            F.sum("ratingCount").alias("totalRatings"),
            F.min("ratingCount").alias("minRatingCount"),
            F.max("ratingCount").alias("maxRatingCount"),
            F.round(F.avg("avgRating"), 3).alias("meanOfAvgRating"),
            F.round(F.expr("percentile_approx(avgRating, 0.5)"), 3).alias("medianAvgRating"))
            .orderBy("popularityDecile").collect()):
        docs.append({"kind": "decile", **r.asDict()})

    docs.append(_correlations(ranked, "all_movies"))
    docs.append({**_correlations(qualified, f"min_{min_ratings}_ratings"), "minRatings": min_ratings})

    for k in OVERLAP_KS:
        overlap = detail.filter((F.col("popularityRank") <= k) & (F.col("ratingRank") <= k)).count()
        docs.append({"kind": "overlap", "k": k, "overlap": overlap,
                     "overlapPct": round(100.0 * overlap / k, 1), "minRatings": min_ratings})

    ts = now_utc()
    for d in docs:
        d["computedAt"] = ts
    coll = get_db().gold_popularity_summary
    coll.delete_many({})
    coll.insert_many(docs)
    report_spark_write("MongoDB: gold_popularity_summary", len(docs))

    for d in docs:
        if d["kind"] != "decile":
            print(d)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-ratings", type=int, default=MIN_RATINGS_TOPN)
    a = ap.parse_args()
    spark = get_spark("S1-popularity-vs-rating")
    try:
        run(spark, a.min_ratings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
