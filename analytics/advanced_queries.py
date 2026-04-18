import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql.functions import (
    col, desc, avg, count, sum as _sum,
    split, array_contains, lower, expr
)
from utils.logger import setup_logger

logger = setup_logger()


def _validate_df(df):
    """Basic validation to ensure dataset quality."""
    if df.rdd.isEmpty():
        raise ValueError("Analytics failed: Silver dataset is empty")

    required_cols = [
        "id", "title", "cast", "director",
        "revenue_musd", "budget_musd"
    ]

    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")


def _prepare_arrays(df):
    """Convert pipe-separated strings to arrays for robust filtering."""
    return (
        df.withColumn("cast_arr", split(col("cast"), "\\|"))
          .withColumn("genres_arr", split(col("genres"), "\\|"))
    )


def _contains_ci(array_col, value):
    """Case-insensitive array match."""
    return array_contains(
        expr(f"transform({array_col}, x -> lower(x))"),
        value.lower()
    )


def run_queries(spark):
    """
    Run analytical queries and store results in Gold analytics layer.
    """

    logger.info("Reading Silver data for analytics")

    df = spark.read.parquet("data/silver/movies")

    # =========================
    # VALIDATION
    # =========================
    _validate_df(df)
    logger.info("Validation passed")

    # =========================
    # ADD ROI (SAFE)
    # =========================
    df = df.withColumn(
        "roi",
        col("revenue_musd") / col("budget_musd")
    ).filter(
        col("budget_musd").isNotNull() & (col("budget_musd") > 0)
    )

    # =========================
    # PREPARE ARRAYS (IMPORTANT UPGRADE)
    # =========================
    df = _prepare_arrays(df)

    os.makedirs("data/gold/analytics", exist_ok=True)

    # =========================
    # 1. Bruce Willis Sci-Fi Action (UPGRADED)
    # =========================
    logger.info("Running Bruce Willis Sci-Fi Action query")

    bruce = df.filter(
        _contains_ci("genres_arr", "science fiction") &
        _contains_ci("genres_arr", "action") &
        _contains_ci("cast_arr", "bruce willis")
    ).select(
        "id", "title", "vote_average", "vote_count", "revenue_musd"
    ).orderBy(
        desc("vote_average"), desc("vote_count")
    )

    bruce.write.mode("overwrite") \
        .parquet("data/gold/analytics/bruce_willis")

    logger.info("Saved Bruce Willis analytics")

    # =========================
    # 2. Tarantino + Uma Thurman (UPGRADED)
    # =========================
    logger.info("Running Tarantino + Uma Thurman query")

    tarantino = df.filter(
        (col("director") == "Quentin Tarantino") &
        _contains_ci("cast_arr", "uma thurman")
    ).select(
        "id", "title", "runtime", "vote_average"
    ).orderBy("runtime")

    tarantino.write.mode("overwrite") \
        .parquet("data/gold/analytics/tarantino_uma")

    logger.info("Saved Tarantino + Uma Thurman analytics")

    # =========================
    # 3. Franchise vs Standalone (FIXED: MEDIAN ROI)
    # =========================
    logger.info("Running franchise vs standalone analysis")

    franchise = df.withColumn(
        "is_franchise",
        col("belongs_to_collection").isNotNull()
    )

    franchise_analysis = franchise.groupBy("is_franchise").agg(
        avg("revenue_musd").alias("mean_revenue"),
        expr("percentile_approx(roi, 0.5)").alias("median_roi"),
        avg("budget_musd").alias("mean_budget"),
        avg("popularity").alias("mean_popularity"),
        avg("vote_average").alias("mean_rating"),
        count("*").alias("movie_count")
    )

    franchise_analysis.write.mode("overwrite") \
        .parquet("data/gold/analytics/franchise_analysis")

    logger.info("Saved franchise analysis")

    # =========================
    # 4. Top Directors
    # =========================
    logger.info("Computing top directors")

    top_directors = df.groupBy("director").agg(
        count("*").alias("movie_count"),
        _sum("revenue_musd").alias("total_revenue"),
        avg("vote_average").alias("avg_rating")
    ).orderBy(desc("total_revenue"))

    top_directors.write.mode("overwrite") \
        .parquet("data/gold/analytics/top_directors")

    logger.info("Saved top directors")

    # =========================
    # 5. Top Franchises
    # =========================
    logger.info("Computing top franchises")

    top_franchises = df.filter(
        col("belongs_to_collection").isNotNull()
    ).groupBy(
        "belongs_to_collection"
    ).agg(
        count("*").alias("movie_count"),
        _sum("revenue_musd").alias("total_revenue"),
        avg("vote_average").alias("avg_rating")
    ).orderBy(desc("total_revenue"))

    top_franchises.write.mode("overwrite") \
        .parquet("data/gold/analytics/top_franchises")

    logger.info("Saved top franchises")

    logger.info("Analytics completed successfully")