import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql.functions import col, desc, asc, when, count, avg, sum as _sum
from utils.udf import performance_udf
from utils.logger import setup_logger

logger = setup_logger()


def _validate_df(df):
    """Validate dataset before KPI computation."""
    if df.rdd.isEmpty():
        raise ValueError("Gold computation failed: dataset is empty")

    required_cols = [
        "id", "title", "budget_musd", "revenue_musd"
    ]

    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")


def _rank_movies(df, metric, top_n=10, ascending=False, condition=None, columns=None):
    """
    Generic reusable ranking function.
    """

    if condition is not None:
        df = df.filter(condition)

    df = df.filter(col(metric).isNotNull())

    order = asc(metric) if ascending else desc(metric)

    result = df.orderBy(order).limit(top_n)

    if columns:
        return result.select(*columns)

    return result.select("id", "title", metric)


def compute_kpis(spark):
    """
    Compute KPIs from Silver dataset and store them in the Gold layer.
    """

    logger.info("Reading Silver data")

    df = spark.read.parquet("data/silver/movies")

    # =========================
    # VALIDATION
    # =========================
    _validate_df(df)
    logger.info("Validation passed")

    # =========================
    # CLEAN DATA
    # =========================
    df = df.filter(
        col("budget_musd").isNotNull() &
        col("revenue_musd").isNotNull()
    )

    # =========================
    # KPI CALCULATIONS
    # =========================
    logger.info("Computing KPI columns")

    df = df.withColumn(
        "profit",
        col("revenue_musd") - col("budget_musd")
    )

    df = df.withColumn(
        "roi",
        when(col("budget_musd") > 0,
             col("revenue_musd") / col("budget_musd"))
    )

    df = df.withColumn(
        "performance",
        performance_udf(col("roi"))
    )

    logger.info("KPI columns created successfully")

    # =========================
    # STANDARD KPIs (REUSABLE ENGINE)
    # =========================
    logger.info("Computing ranking KPIs")

    kpis = {
        "top_revenue": _rank_movies(df, "revenue_musd"),
        "top_budget": _rank_movies(df, "budget_musd"),
        "top_profit": _rank_movies(df, "profit"),
        "lowest_profit": _rank_movies(df, "profit", ascending=True),

        "top_roi": _rank_movies(df, "roi", condition=col("budget_musd") >= 10),
        "lowest_roi": _rank_movies(df, "roi", ascending=True, condition=col("budget_musd") >= 10),

        "most_voted": _rank_movies(df, "vote_count"),
        "highest_rated": _rank_movies(df, "vote_average", condition=col("vote_count") >= 10),
        "lowest_rated": _rank_movies(df, "vote_average", ascending=True, condition=col("vote_count") >= 10),

        "most_popular": _rank_movies(df, "popularity")
    }

    # =========================
    # SAVE STANDARD KPIs
    # =========================
    for name, dataframe in kpis.items():
        path = f"data/gold/kpis/{name}"
        os.makedirs(path, exist_ok=True)

        logger.info(f"Saving KPI: {name}")

        try:
            dataframe.write.mode("overwrite").parquet(path)
        except Exception as e:
            logger.error(f"Failed to save KPI {name}: {str(e)}")
            raise

    logger.info("All ranking KPIs saved successfully")

    # =========================
    # DIRECTOR KPIs
    # =========================
    logger.info("Computing director performance KPIs")

    director_kpis = df.groupBy("director").agg(
        count("*").alias("movie_count"),
        _sum("revenue_musd").alias("total_revenue"),
        avg("vote_average").alias("avg_rating")
    )

    director_kpis.write.mode("overwrite") \
        .parquet("data/gold/kpis/director_performance")

    logger.info("Director KPIs saved")

    # =========================
    # FRANCHISE KPIs
    # =========================
    logger.info("Computing franchise performance KPIs")

    franchise_kpis = df.filter(
        col("belongs_to_collection").isNotNull()
    ).groupBy("belongs_to_collection").agg(
        count("*").alias("movie_count"),
        _sum("revenue_musd").alias("total_revenue"),
        avg("budget_musd").alias("avg_budget"),
        avg("vote_average").alias("avg_rating")
    )

    franchise_kpis.write.mode("overwrite") \
        .parquet("data/gold/kpis/franchise_performance")

    logger.info("Franchise KPIs saved")

    logger.info("Gold KPIs successfully generated")