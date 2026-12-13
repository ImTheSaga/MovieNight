import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StructType

from movienight.config import (DB_NAME, MONGO_SPARK_PACKAGE, SPARK_DRIVER_MEMORY, SPARK_MASTER,
                               SPARK_MONGO_URI)
from movienight.db import get_db
from movienight.utils import SPARK_WRITE_ENV, report_spark_write

NO_GENRE = "(no genres listed)"
SILVER_ROOT = Path(__file__).resolve().parents[3] / "data" / "silver"


def configure_windows_hadoop() -> None:
    if sys.platform != "win32":
        return
    hadoop_home = os.environ.get("MOVIENIGHT_HADOOP_HOME") or os.environ.get("HADOOP_HOME")
    if not hadoop_home:
        return
    bin_dir = Path(hadoop_home) / "bin"
    for filename in ("winutils.exe", "hadoop.dll"):
        if not (bin_dir / filename).is_file():
            raise FileNotFoundError(
                f"Hadoop Windows utility not found: {bin_dir / filename}. "
                "Set MOVIENIGHT_HADOOP_HOME to a compatible Hadoop installation."
            )
    os.environ["HADOOP_HOME"] = hadoop_home
    path = os.environ.get("PATH", "")
    entries = path.split(os.pathsep) if path else []
    normalized_bin = os.path.normcase(os.path.normpath(str(bin_dir)))
    entries = [entry for entry in entries if os.path.normcase(os.path.normpath(entry)) != normalized_bin]
    os.environ["PATH"] = os.pathsep.join([str(bin_dir), *entries])


def get_spark(app_name: str) -> SparkSession:
    configure_windows_hadoop()
    spark = (
        SparkSession.builder.appName(app_name)
        .master(SPARK_MASTER)
        .config("spark.jars.packages", MONGO_SPARK_PACKAGE)
        .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", "24")
        # Smaller MongoDB read partitions prevent single-thread BSON spikes (default is 64 MB)
        .config("spark.mongodb.read.partitioner.options.chunkSize", 8)
        # Spill cached data to disk instead of crashing with OOM when memory fills up
        .config("spark.memory.fraction", "0.6")
        .config("spark.mongodb.read.connection.uri", SPARK_MONGO_URI)
        .config("spark.mongodb.write.connection.uri", SPARK_MONGO_URI)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_collection(spark: SparkSession, name: str, schema: StructType = None) -> DataFrame: # type: ignore
    reader = spark.read.format("mongodb").option("database", DB_NAME).option("collection", name)
    if schema is not None:
        reader = reader.schema(schema)
    return reader.load()


def read_silver_dataset(spark: SparkSession, name: str) -> DataFrame:
    if name not in {"movies", "ratings", "tags"}:
        raise ValueError(f"Unknown Silver dataset: {name}")
    path = SILVER_ROOT / name
    if not path.exists():
        raise FileNotFoundError(
            f"Silver dataset not found at {path}. "
            "Run `uv run --env-file .env python -m movienight.spark.silver` first."
        )
    return spark.read.parquet(str(path))


def movies_df(spark) -> DataFrame:
    return read_silver_dataset(spark, "movies").select("movieId", "title", "year", "genres")


def ratings_df(spark) -> DataFrame:
    return read_silver_dataset(spark, "ratings").select("movieId", "rating")


def tags_df(spark) -> DataFrame:
    return read_silver_dataset(spark, "tags").select("userId", "movieId", "tag")


def movie_stats(ratings: DataFrame) -> DataFrame:
    return ratings.groupBy("movieId").agg(
        F.count("*").alias("ratingCount"),
        F.round(F.avg("rating"), 3).alias("avgRating"),
    )


def write_gold(df: DataFrame, collection: str) -> None:
    """Replace the content of a gold collection WITHOUT dropping it, so the validator and the
    indexes created by setup_db / indexes survive (Spark's 'overwrite' would drop them)."""
    report_count = os.environ.get(SPARK_WRITE_ENV) == "1"
    cached_here = report_count and not df.is_cached
    if cached_here:
        df.cache()
    try:
        get_db()[collection].delete_many({})
        (
            df.withColumn("computedAt", F.current_timestamp())
            .write.format("mongodb")
            .mode("append")
            .option("database", DB_NAME)
            .option("collection", collection)
            .option("ignoreNullValues", "true")
            .save()
        )
        if report_count:
            report_spark_write(f"MongoDB: {collection}", df.count())
    finally:
        if cached_here:
            df.unpersist()


def now_utc():
    return datetime.now(timezone.utc)
