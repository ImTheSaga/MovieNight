import os
import sys
import unittest
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

from movienight.spark.silver import (
    REJECT_REASON,
    _clean_tags,
    _rejection_reason_counts,
)


class SilverCleaningTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ["PYSPARK_PYTHON"] = sys.executable
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("silver-cleaning-tests")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_tag_duplicates_use_normalized_key_and_keep_one_valid_row(self):
        tag_schema = StructType([
            StructField("userId", IntegerType()),
            StructField("movieId", IntegerType()),
            StructField("tag", StringType()),
            StructField("timestamp", TimestampType()),
        ])
        movie_schema = StructType([StructField("movieId", IntegerType())])
        timestamp = datetime(2010, 1, 1)
        later = datetime(2011, 1, 1)
        source = self.spark.createDataFrame([
            (1, 10, "Cool", timestamp),
            (1, 10, " cool ", later),
            (2, 10, "Cool", later),
        ], tag_schema)
        movies = self.spark.createDataFrame([(10,)], movie_schema)

        cleaned = _clean_tags(source, movies)
        self.assertEqual(cleaned.filter(cleaned[REJECT_REASON] == "").count(), 2)
        duplicates = cleaned.filter(
            cleaned[REJECT_REASON] == "duplicate_user_movie_tag"
        ).select("userId", "movieId", "tag").collect()
        self.assertEqual(len(duplicates), 1)
        self.assertEqual(
            (duplicates[0]["userId"], duplicates[0]["movieId"], duplicates[0]["tag"]),
            (1, 10, "cool"),
        )

    def test_rejection_counts_split_multiple_reasons_per_row(self):
        schema = StructType([StructField(REJECT_REASON, StringType())])
        classified = self.spark.createDataFrame([
            ("invalid_user_id|missing_tag",),
            ("missing_tag",),
            ("",),
        ], schema)

        self.assertEqual(
            _rejection_reason_counts(classified),
            [("invalid_user_id", 1), ("missing_tag", 2)],
        )


if __name__ == "__main__":
    unittest.main()
