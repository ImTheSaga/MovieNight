"""Runs Spark analytics S1-S6 in one Spark session after Silver is prepared.

  uv run --env-file .env python -m movienight.spark.silver
  uv run --env-file .env python -m movienight.spark.run_all
"""
from movienight.spark import (
    s1_popularity_vs_rating,
    s2_genre_analysis,
    s3_ratings_and_popularity_trend,
    s4_top10_by_genre,
    s5_tags,
    s6_als_model_evaluation,
)
from movienight.spark.common import get_spark

JOBS = (
    ("S1", s1_popularity_vs_rating),
    ("S2", s2_genre_analysis),
    ("S3", s3_ratings_and_popularity_trend),
    ("S4", s4_top10_by_genre),
    ("S5", s5_tags),
    ("S6", s6_als_model_evaluation),
)


def run_all_queries(spark):
    for name, module in JOBS:
        print(f"\n######## {name} ########")
        try:
            module.run(spark)
        finally:
            spark.catalog.clearCache()


def main():
    spark = get_spark("MovieNight-all-spark")
    try:
        run_all_queries(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
