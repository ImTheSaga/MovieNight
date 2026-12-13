"""
S4 - Top 10 movies per genre by average rating, with a minimum rating-count threshold,
ranked with a Spark window function.

Prepare Silver first:
  uv run --env-file .env python -m movienight.spark.silver
  uv run python -m movienight.spark.s4_top10_by_genre [--min-ratings 500]
"""
import argparse

from pyspark.sql import Window, functions as F

from movienight.config import MIN_RATINGS_TOPN
from movienight.spark.common import NO_GENRE, get_spark, movie_stats, movies_df, ratings_df, write_gold


def run(spark, min_ratings=MIN_RATINGS_TOPN):
    stats = movie_stats(ratings_df(spark)).filter(F.col("ratingCount") >= min_ratings)
    exploded = (stats.join(movies_df(spark), "movieId")
                     .withColumn("genre", F.explode("genres"))
                     .filter(F.col("genre") != NO_GENRE))

    w = Window.partitionBy("genre").orderBy(F.desc("avgRating"), F.desc("ratingCount"), "movieId")
    top10 = (exploded.withColumn("rank", F.row_number().over(w))
                     .filter(F.col("rank") <= 10)
                     .select("genre", "rank", "movieId", "title", "year", "ratingCount", "avgRating")
                     .withColumn("minRatings", F.lit(min_ratings)))

    top10 = top10.cache()
    write_gold(top10, "gold_top10_by_genre")

    short = top10.groupBy("genre").count().filter(F.col("count") < 10).collect()
    for r in short:
        print(f"[warn] genre {r['genre']!r} has only {r['count']} movies with >= {min_ratings} ratings; "
              f"lower --min-ratings if you need 10.")
    top10.orderBy("genre", "rank").show(30, truncate=False)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-ratings", type=int, default=MIN_RATINGS_TOPN)
    a = ap.parse_args()
    spark = get_spark("S4-top10-by-genre")
    try:
        run(spark, a.min_ratings)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
