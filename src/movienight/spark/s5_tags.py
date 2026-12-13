"""
S5 - Most frequently used tags + how tag usage varies across genres.

Outputs:
  gold_tag_frequency  top TOP_TAGS tags overall (uses, distinct movies/users, share)
  gold_tag_by_genre   top TOP_PER_GENRE tags per genre with:
                        share = uses / all tag uses in that genre
                        lift  = share in genre / share across all genres  (>1 => distinctive)

  uv run --env-file .env python -m movienight.spark.silver
  uv run --env-file .env python -m movienight.spark.s5_tags
"""
from pyspark.sql import Window, functions as F

from movienight.spark.common import NO_GENRE, get_spark, movies_df, tags_df, write_gold

TOP_TAGS = 200
TOP_PER_GENRE = 15


def run(spark):
    tags = (tags_df(spark)
            .select("userId", "movieId", F.lower(F.trim("tag")).alias("tag"))
            .filter(F.col("tag").isNotNull() & (F.col("tag") != ""))
            .dropDuplicates(["userId", "movieId", "tag"])
            .cache())
    total_uses = tags.count()

    # ---- overall frequency
    freq = tags.groupBy("tag").agg(
        F.count("*").alias("uses"),
        F.countDistinct("movieId").alias("distinctMovies"),
        F.countDistinct("userId").alias("distinctUsers"),
    )
    w = Window.orderBy(F.desc("uses"), "tag")
    top = (freq.withColumn("rank", F.row_number().over(w))
               .filter(F.col("rank") <= TOP_TAGS)
               .withColumn("sharePct", F.round(100.0 * F.col("uses") / F.lit(float(total_uses)), 4)))
    write_gold(top, "gold_tag_frequency")

    # ---- per genre
    movie_genre = (movies_df(spark).select("movieId", F.explode("genres").alias("genre"))
                   .filter(F.col("genre") != NO_GENRE))
    gc = (tags.join(movie_genre, "movieId")
              .groupBy("genre", "tag")
              .agg(F.count("*").alias("uses"), F.countDistinct("movieId").alias("distinctMovies"))
              .cache())
    grand = float(gc.agg(F.sum("uses")).first()[0])
    genre_total = gc.groupBy("genre").agg(F.sum("uses").alias("genreTotal"))
    tag_total = gc.groupBy("tag").agg(F.sum("uses").alias("tagTotal"))

    j = (gc.join(genre_total, "genre").join(tag_total, "tag")
           .withColumn("share", F.col("uses") / F.col("genreTotal"))
           .withColumn("lift", F.col("share") / (F.col("tagTotal") / F.lit(grand))))
    wg = Window.partitionBy("genre").orderBy(F.desc("uses"), "tag")
    by_genre = (j.withColumn("rank", F.row_number().over(wg))
                 .filter(F.col("rank") <= TOP_PER_GENRE)
                 .select("genre", "tag", "rank", "uses", "distinctMovies",
                         F.round("share", 5).alias("share"), F.round("lift", 3).alias("lift")))
    write_gold(by_genre, "gold_tag_by_genre")

    print("Top 15 tags overall:")
    top.orderBy("rank").select("rank", "tag", "uses", "distinctMovies", "sharePct").show(15, truncate=False)
    print("Top 5 tags for Horror and Comedy:")
    by_genre.filter(F.col("genre").isin("Horror", "Comedy") & (F.col("rank") <= 5)) \
            .orderBy("genre", "rank").show(truncate=False)


def main():
    spark = get_spark("S5-tags")
    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
