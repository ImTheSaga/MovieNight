"""S2 - Compare rating volume and average rating across genres.

Run:
  uv run --env-file .env python -m movienight.spark.silver
  uv run --env-file .env python -m movienight.spark.s2_genre_analysis
"""
from movienight.spark.common import (
    NO_GENRE,
    get_spark,
    write_gold,
)
from movienight.spark.silver import read_silver_movies, read_silver_ratings


def run(spark):
    # Keep the views narrow while expressing the join, explode, aggregates, and
    # ranking windows in Spark SQL. S3-S6 retain DataFrame API implementations.
    read_silver_movies(spark).select("movieId", "genres").createOrReplaceTempView(
        "s2_movies"
    )
    read_silver_ratings(spark).select("movieId", "rating").createOrReplaceTempView(
        "s2_ratings"
    )

    results = spark.sql(f"""
        WITH genre_ratings AS (
            SELECT genre, ratings.rating AS rating
            FROM s2_ratings AS ratings
            INNER JOIN s2_movies AS movies
                ON ratings.movieId = movies.movieId
            LATERAL VIEW EXPLODE(movies.genres) expanded AS genre
            WHERE genre <> '{NO_GENRE}'
        ),
        genre_averages AS (
            SELECT
                genre,
                COUNT(*) AS ratingCount,
                ROUND(AVG(rating), 3) AS avgRating
            FROM genre_ratings
            GROUP BY genre
        )
        SELECT
            genre,
            ratingCount,
            avgRating,
            ROW_NUMBER() OVER (
                ORDER BY ratingCount DESC, genre ASC
            ) AS ratingVolumeRank,
            ROW_NUMBER() OVER (
                ORDER BY avgRating DESC, ratingCount DESC, genre ASC
            ) AS averageRatingRank
        FROM genre_averages
    """).cache()

    write_gold(results, "gold_genre_stats")
    results.orderBy("ratingVolumeRank").show(30, truncate=False)
    return results


def main():
    spark = get_spark("S2-genre-analysis")
    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
