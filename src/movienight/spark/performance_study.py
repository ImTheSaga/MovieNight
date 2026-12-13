"""Compare S2's genre join with and without a broadcast hint.

Run after preparing Silver:
  uv run --env-file .env python spark/run.py performance

The query reads Silver Parquet directly so this benchmark isolates the join
optimization from MongoDB startup and connector transfer time.
"""
from time import perf_counter

from pyspark.sql import SparkSession

from movienight.config import SPARK_DRIVER_MEMORY, SPARK_MASTER
from movienight.spark.common import NO_GENRE, configure_windows_hadoop
from movienight.spark.silver import read_silver_movies, read_silver_ratings


def _genre_query(spark, *, broadcast_movies):
    hint = "/*+ BROADCAST(movies) */" if broadcast_movies else ""
    return spark.sql(f"""
        SELECT {hint}
            genre,
            COUNT(*) AS ratingCount,
            ROUND(AVG(ratings.rating), 3) AS avgRating
        FROM perf_ratings AS ratings
        INNER JOIN perf_movies AS movies
            ON ratings.movieId = movies.movieId
        LATERAL VIEW EXPLODE(movies.genres) expanded AS genre
        WHERE genre <> '{NO_GENRE}'
        GROUP BY genre
        ORDER BY ratingCount DESC, genre ASC
    """)


def _measure(spark, label, *, broadcast_movies):
    result = _genre_query(spark, broadcast_movies=broadcast_movies)
    print(f"\n=== {label} ===")
    result.explain(mode="formatted")
    started = perf_counter()
    rows = result.collect()
    elapsed = perf_counter() - started
    print(f"elapsed_seconds={elapsed:.3f}; output_rows={len(rows)}")
    print("genre | ratingCount | avgRating")
    for row in rows:
        print(f"{row['genre']} | {row['ratingCount']} | {row['avgRating']}")
    return elapsed, rows


def run(spark):
    read_silver_movies(spark).select("movieId", "genres").createOrReplaceTempView(
        "perf_movies"
    )
    read_silver_ratings(spark).select("movieId", "rating").createOrReplaceTempView(
        "perf_ratings"
    )

    # Disable adaptive re-planning and automatic broadcast for a stable baseline.
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    baseline, baseline_rows = _measure(
        spark, "baseline: no broadcast", broadcast_movies=False
    )

    spark.catalog.clearCache()
    optimized, optimized_rows = _measure(
        spark,
        "optimized: broadcast the movie dimension",
        broadcast_movies=True,
    )
    if baseline_rows != optimized_rows:
        raise RuntimeError("The baseline and optimized queries returned different rows.")
    print("result_rows_match=True")
    print(f"\nbaseline_seconds={baseline:.3f}")
    print(f"optimized_seconds={optimized:.3f}")
    if optimized:
        print(f"speedup={baseline / optimized:.3f}x")


def main():
    configure_windows_hadoop()
    spark = (
        SparkSession.builder.appName("MovieNight-S2-performance-study")
        .master(SPARK_MASTER)
        .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", "24")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
