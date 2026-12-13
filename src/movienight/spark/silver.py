"""Build cleaned Silver Parquet datasets from the MongoDB source collections.

Run this before any Spark analytics job:
  uv run --env-file .env python -m movienight.spark.silver

MovieLens links are embedded in movies, so the Silver inputs are movies, ratings, and tags.
Invalid rows are written to data/silver/_quarantine without modifying MongoDB.
"""
import argparse

from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window
from pyspark.storagelevel import StorageLevel

from movienight.spark.common import (
    SILVER_ROOT,
    get_spark,
    read_collection,
    read_silver_dataset,
)
from movienight.utils import report_spark_write

REJECT_REASON = "_silverRejectReason"

MOVIES_SOURCE_SCHEMA = StructType([
    StructField("_id", IntegerType()),
    StructField("title", StringType()),
    StructField("titleRaw", StringType()),
    StructField("year", IntegerType()),
    StructField("genres", ArrayType(StringType())),
    StructField(
        "links",
        StructType([
            StructField("imdbId", StringType()),
            StructField("tmdbId", IntegerType()),
        ]),
    ),
])
RATINGS_SOURCE_SCHEMA = StructType([
    StructField("userId", IntegerType()),
    StructField("movieId", IntegerType()),
    StructField("rating", DoubleType()),
    StructField("timestamp", TimestampType()),
])
TAGS_SOURCE_SCHEMA = StructType([
    StructField("userId", IntegerType()),
    StructField("movieId", IntegerType()),
    StructField("tag", StringType()),
    StructField("timestamp", TimestampType()),
])


def _reason_column(conditions: list[tuple[Column, str]]) -> Column:
    return F.concat_ws(
        "|",
        *[F.when(condition, F.lit(reason)) for condition, reason in conditions],
    )


def _clean_movies(source: DataFrame) -> DataFrame:
    genres = F.array_distinct(
        F.filter(
            F.transform(F.col("genres"), lambda genre: F.trim(genre)),
            lambda genre: genre.isNotNull() & (genre != ""),
        )
    )
    movies = source.select(
        F.col("_id").alias("movieId"),
        F.trim("title").alias("title"),
        "titleRaw",
        "year",
        genres.alias("genres"),
        F.when(
            F.col("links").isNull(),
            F.lit(None).cast(MOVIES_SOURCE_SCHEMA["links"].dataType),
        ).otherwise(
            F.struct(
                F.trim(F.col("links.imdbId")).alias("imdbId"),
                F.col("links.tmdbId").alias("tmdbId"),
            )
        ).alias("links"),
    )
    return movies.withColumn(
        REJECT_REASON,
        _reason_column([
            (F.col("movieId").isNull() | (F.col("movieId") <= 0), "invalid_movie_id"),
            (F.col("title").isNull() | (F.col("title") == ""), "missing_title"),
            (
                F.col("year").isNotNull()
                & ~F.col("year").between(1870, 2100),
                "invalid_year",
            ),
            (
                F.col("genres").isNull() | (F.size("genres") == 0),
                "missing_genres",
            ),
            (
                F.col("links.imdbId").isNotNull()
                & ~F.trim(F.col("links.imdbId")).rlike(r"^[0-9]+$"),
                "invalid_imdb_id",
            ),
            (
                F.col("links.tmdbId").isNotNull()
                & (F.col("links.tmdbId") <= 0),
                "invalid_tmdb_id",
            ),
        ]),
    )


def _movie_reference(source: DataFrame, movie_ids: DataFrame) -> DataFrame:
    known_movies = F.broadcast(
        movie_ids.select("movieId").distinct().withColumn("_movieExists", F.lit(True))
    )
    return source.join(known_movies, "movieId", "left")


def _clean_ratings(source: DataFrame, movie_ids: DataFrame) -> DataFrame:
    ratings = _movie_reference(source, movie_ids).withColumn(
        "_duplicateCount",
        F.count("*").over(Window.partitionBy("userId", "movieId")),
    ).withColumn("ratingYear", F.year("timestamp"))
    rating_is_off_half_star = (
        F.abs(F.col("rating") * 2.0 - F.round(F.col("rating") * 2.0)) > 1e-8
    )
    return ratings.withColumn(
        REJECT_REASON,
        _reason_column([
            (F.col("userId").isNull() | (F.col("userId") <= 0), "invalid_user_id"),
            (F.col("movieId").isNull() | (F.col("movieId") <= 0), "invalid_movie_id"),
            (
                F.col("rating").isNull()
                | ~F.col("rating").between(0.5, 5.0),
                "rating_out_of_range",
            ),
            (rating_is_off_half_star, "rating_not_half_star"),
            (F.col("timestamp").isNull(), "missing_timestamp"),
            (
                F.col("timestamp").isNotNull()
                & (
                    (F.col("timestamp") < F.to_timestamp(F.lit("1970-01-01")))
                    | (F.col("timestamp") > F.current_timestamp())
                ),
                "invalid_timestamp",
            ),
            (F.col("_movieExists").isNull(), "unknown_movie_id"),
            (F.col("_duplicateCount") > 1, "duplicate_user_movie"),
        ]),
    ).drop("_movieExists", "_duplicateCount")


def _clean_tags(source: DataFrame, movie_ids: DataFrame) -> DataFrame:
    tags = _movie_reference(source, movie_ids).select(
        "userId",
        "movieId",
        F.trim("tag").alias("tag"),
        "timestamp",
        F.year("timestamp").alias("tagYear"),
        "_movieExists",
    )
    classified = tags.withColumn(
        REJECT_REASON,
        _reason_column([
            (F.col("userId").isNull() | (F.col("userId") <= 0), "invalid_user_id"),
            (F.col("movieId").isNull() | (F.col("movieId") <= 0), "invalid_movie_id"),
            (F.col("tag").isNull() | (F.col("tag") == ""), "missing_tag"),
            (F.col("timestamp").isNull(), "missing_timestamp"),
            (
                F.col("timestamp").isNotNull()
                & (
                    (F.col("timestamp") < F.to_timestamp(F.lit("1970-01-01")))
                    | (F.col("timestamp") > F.current_timestamp())
                ),
                "invalid_timestamp",
            ),
            (F.col("_movieExists").isNull(), "unknown_movie_id"),
        ]),
    ).drop("_movieExists")
    invalid = classified.filter(F.col(REJECT_REASON) != "")
    duplicate_window = Window.partitionBy(
        "userId",
        "movieId",
        F.lower(F.trim(F.col("tag"))),
    ).orderBy(F.col("timestamp").asc(), F.col("tag").asc())
    valid = (
        classified.filter(F.col(REJECT_REASON) == "")
        .withColumn("_duplicateRank", F.row_number().over(duplicate_window))
        .withColumn(
            REJECT_REASON,
            F.when(
                F.col("_duplicateRank") > 1,
                F.lit("duplicate_user_movie_tag"),
            ).otherwise(F.lit("")),
        )
        .drop("_duplicateRank")
    )
    return valid.unionByName(invalid)


def _rejection_reason_counts(classified: DataFrame) -> list[tuple[str, int]]:
    counts = (
        classified.filter(F.col(REJECT_REASON) != "")
        .select(F.explode(F.split(F.col(REJECT_REASON), r"\|")).alias("reason"))
        .groupBy("reason")
        .count()
        .orderBy("reason")
        .collect()
    )
    return [(row["reason"], int(row["count"])) for row in counts]


def _write_dataset(
    spark: SparkSession,
    name: str,
    classified: DataFrame,
    partition_by: tuple[str, ...] = (),
) -> DataFrame:
    silver_path = SILVER_ROOT / name
    quarantine_path = SILVER_ROOT / "_quarantine" / name
    cached = classified.persist(StorageLevel.DISK_ONLY)
    try:
        counts = cached.agg(
            F.count("*").alias("sourceCount"),
            F.sum(F.when(F.col(REJECT_REASON) == "", 1).otherwise(0)).alias("silverCount"),
            F.sum(F.when(F.col(REJECT_REASON) != "", 1).otherwise(0)).alias("quarantineCount"),
        ).first()
        source_count = int(counts["sourceCount"])
        silver_count = int(counts["silverCount"])
        quarantine_count = int(counts["quarantineCount"])
        rejection_counts = _rejection_reason_counts(cached)

        valid = cached.filter(F.col(REJECT_REASON) == "").drop(REJECT_REASON)
        rejected = (
            cached.filter(F.col(REJECT_REASON) != "")
            .withColumnRenamed(REJECT_REASON, "rejectReason")
        )

        valid_writer = valid.write.mode("overwrite").option("compression", "snappy")
        rejected_writer = rejected.write.mode("overwrite").option("compression", "snappy")
        if partition_by:
            valid_writer = valid_writer.partitionBy(*partition_by)
            rejected_writer = rejected_writer.partitionBy(*partition_by)
        valid_writer.parquet(str(silver_path))
        rejected_writer.parquet(str(quarantine_path))

        if silver_count == 0:
            raise ValueError(
                f"{name} has no valid rows. Rejected rows are preserved at {quarantine_path}."
            )

        saved = spark.read.parquet(str(silver_path))
        saved_count = saved.count()
        if saved_count != silver_count:
            raise RuntimeError(
                f"{name} Silver count mismatch: classified {silver_count}, saved {saved_count}."
            )
        if quarantine_count:
            saved_rejects = spark.read.parquet(str(quarantine_path))
            reject_count = saved_rejects.count()
            if reject_count != quarantine_count:
                raise RuntimeError(
                    f"{name} quarantine count mismatch: classified {quarantine_count}, "
                    f"saved {reject_count}."
                )

        report_spark_write(f"Silver: {name}", saved_count)
        report_spark_write(f"Silver quarantine: {name}", quarantine_count)
        print(
            f"[Silver] {name}: source={source_count:,}, "
            f"silver={silver_count:,}, quarantined={quarantine_count:,}"
        )
        if rejection_counts:
            details = ", ".join(
                f"{reason}={count:,}" for reason, count in rejection_counts
            )
            print(
                f"[Silver] {name} quarantined by reason "
                f"(counts may overlap): {details}"
            )
        else:
            print(f"[Silver] {name} quarantined by reason: none")
        return saved
    finally:
        cached.unpersist()


def read_silver_movies(spark: SparkSession) -> DataFrame:
    return read_silver_dataset(spark, "movies")


def read_silver_ratings(spark: SparkSession) -> DataFrame:
    return read_silver_dataset(spark, "ratings")


def read_silver_tags(spark: SparkSession) -> DataFrame:
    return read_silver_dataset(spark, "tags")


def prepare_silver(spark: SparkSession) -> None:
    movies = _write_dataset(
        spark,
        "movies",
        _clean_movies(read_collection(spark, "movies", MOVIES_SOURCE_SCHEMA)),
    )
    movie_ids = movies.select("movieId")

    ratings = _clean_ratings(
        read_collection(spark, "ratings", RATINGS_SOURCE_SCHEMA),
        movie_ids,
    )
    _write_dataset(spark, "ratings", ratings, partition_by=("ratingYear",))

    tags = _clean_tags(
        read_collection(spark, "tags", TAGS_SOURCE_SCHEMA),
        movie_ids,
    )
    _write_dataset(spark, "tags", tags, partition_by=("tagYear",))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()

    spark = get_spark("Silver-layer-preparation")
    try:
        prepare_silver(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
