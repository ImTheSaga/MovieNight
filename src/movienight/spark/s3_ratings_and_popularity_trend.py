"""S3 - Analyze rating and popularity trends by genre and decade.

Run:
  uv run --env-file .env python -m movienight.spark.silver
  uv run --env-file .env python -m movienight.spark.s3_ratings_and_popularity_trend
"""
from pyspark.sql import Window, functions as F

from movienight.spark.common import (
    NO_GENRE,
    get_spark,
    write_gold,
)
from movienight.spark.silver import read_silver_movies, read_silver_ratings


def run(spark):
    rating_stats = read_silver_ratings(spark).groupBy("movieId").agg(
        F.count("*").alias("ratingCount"),
        F.sum("rating").alias("ratingSum"),
    )
    movies = read_silver_movies(spark).select("movieId", "year", "genres")

    by_genre_decade = (
        rating_stats
        .join(F.broadcast(movies), "movieId")
        .filter(F.col("year").isNotNull())
        .withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int"))
        .withColumn("genre", F.explode("genres"))
        .filter(F.col("genre") != NO_GENRE)
        .groupBy("genre", "decade")
        .agg(
            F.count("*").alias("movieCount"),
            F.sum("ratingCount").alias("totalRatings"),
            F.round(
                F.sum("ratingSum") / F.sum("ratingCount"),
                3,
            ).alias("avgRating"),
        )
        .withColumn(
            "avgRatingsPerMovie",
            F.round(F.col("totalRatings") / F.col("movieCount"), 1),
        )
    )

    popularity_window = Window.partitionBy("genre").orderBy(
        F.desc("totalRatings"), F.desc("movieCount"), F.asc("decade")
    )
    rating_window = Window.partitionBy("genre").orderBy(
        F.desc("avgRating"), F.desc("totalRatings"), F.asc("decade")
    )

    results = (
        by_genre_decade
        .withColumn("popularityRank", F.row_number().over(popularity_window))
        .withColumn("ratingRank", F.row_number().over(rating_window))
        .select(
            "genre",
            "decade",
            "movieCount",
            "totalRatings",
            "avgRatingsPerMovie",
            "avgRating",
            "popularityRank",
            "ratingRank",
        )
        .cache()
    )

    write_gold(results, "gold_decade_trends")
    results.orderBy("genre", "decade").show(100, truncate=False)
    return results


def main():
    spark = get_spark("S3-ratings-popularity-trends")
    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()