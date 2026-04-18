
import os
import time
from ingestion.tmdb_ingestion import fetch_and_store_raw
from processing.bronze_to_silver import transform_to_silver
from processing.silver_to_gold import compute_kpis
from analytics.advanced_queries import run_queries
from analytics.visualization import run_visualizations
from utils.logger import setup_logger
from pyspark.sql import SparkSession


def create_spark():
    return (
        SparkSession.builder
        .appName("TMDB Pipeline")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def _validate_path(path, description):
    """Validate that a required output path exists."""
    if not os.path.exists(path):
        raise ValueError(f"{description} not found at {path}")


def run_pipeline():
    logger = setup_logger()
    logger.info("========== PIPELINE STARTED ==========")

    start_time = time.time()
    spark = None

    try:
        # =========================
        # SETUP
        # =========================
        logger.info("Setting up directories")

        os.makedirs("data/bronze", exist_ok=True)
        os.makedirs("data/silver", exist_ok=True)
        os.makedirs("data/gold", exist_ok=True)
        os.makedirs("outputs", exist_ok=True)

        spark = create_spark()
        logger.info("Spark session created")

        # =========================
        # BRONZE
        # =========================
        logger.info("Starting Bronze layer (ingestion)")
        t = time.time()

        try:
            fetch_and_store_raw()
        except Exception as e:
            logger.error(f"Bronze stage failed: {e}")
            raise

        logger.info(f"Bronze completed in {time.time() - t:.2f}s")

        _validate_path("data/bronze/movies.json", "Bronze data")

        # =========================
        # SILVER
        # =========================
        logger.info("Starting Silver layer (transformation)")
        t = time.time()

        try:
            transform_to_silver(spark)
        except Exception as e:
            logger.error(f"Silver stage failed: {e}")
            raise

        logger.info(f"Silver completed in {time.time() - t:.2f}s")

        _validate_path("data/silver/movies", "Silver dataset")

        # =========================
        # GOLD
        # =========================
        logger.info("Starting Gold layer (KPIs)")
        t = time.time()

        try:
            compute_kpis(spark)
        except Exception as e:
            logger.error(f"Gold stage failed: {e}")
            raise

        logger.info(f"Gold completed in {time.time() - t:.2f}s")

        _validate_path("data/gold/kpis", "Gold KPIs")

        # =========================
        # ANALYTICS
        # =========================
        logger.info("Starting Analytics layer")
        t = time.time()

        try:
            run_queries(spark)
        except Exception as e:
            logger.error(f"Analytics stage failed: {e}")
            raise

        logger.info(f"Analytics completed in {time.time() - t:.2f}s")

        _validate_path("data/gold/analytics", "Analytics outputs")

        # =========================
        # VISUALIZATION
        # =========================
        logger.info("Starting Visualization layer")
        t = time.time()

        try:
            run_visualizations(spark)
        except Exception as e:
            logger.error(f"Visualization stage failed: {e}")
            raise

        logger.info(f"Visualization completed in {time.time() - t:.2f}s")

        _validate_path("outputs", "Visualization outputs")

        # =========================
        # FINAL SUMMARY
        # =========================
        total_time = time.time() - start_time

        logger.info("========== PIPELINE COMPLETED SUCCESSFULLY ==========")
        logger.info(f"Total execution time: {total_time:.2f}s")

    except Exception:
        logger.error("========== PIPELINE FAILED ==========", exc_info=True)

    finally:
        if spark:
            spark.stop()
            logger.info("Spark session stopped")


if __name__ == "__main__":
    run_pipeline()
