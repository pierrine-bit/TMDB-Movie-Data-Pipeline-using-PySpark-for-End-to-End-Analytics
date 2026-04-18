import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql.functions import col, expr, concat_ws, when, size
from pyspark.sql.types import StringType
from utils.logger import setup_logger

logger = setup_logger()


# =========================
# VALIDATION
# =========================
def _validate_input(df):
    if df.rdd.isEmpty():
        raise ValueError("Bronze dataset is empty — ingestion failed")

    required_cols = ["movie", "credits"]
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(f"Bronze schema missing required fields: {missing}")


# =========================
# CLEANING HELPERS
# =========================
def _replace_empty_with_null(df):
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(
                field.name,
                when(col(field.name) == "", None).otherwise(col(field.name))
            )
    return df


# =========================
# MAIN TRANSFORMATION
# =========================
def transform_to_silver(spark):

    logger.info("========== SILVER TRANSFORMATION STARTED ==========")

    input_path = "data/bronze/movies.json"

    if not os.path.exists(input_path):
        raise ValueError("Bronze file not found — ingestion did not run")

    df = spark.read.json(input_path)

    # -------------------------
    # INITIAL VALIDATION
    # -------------------------
    _validate_input(df)
    logger.info("Bronze validation passed")

    # -------------------------
    # FLATTEN STRUCTURE
    # -------------------------
    df = df.select(
        col("movie.id").alias("id"),
        col("movie.title").alias("title"),
        col("movie.release_date").alias("release_date"),
        col("movie.original_language").alias("original_language"),

        col("movie.belongs_to_collection.name").alias("belongs_to_collection"),
        col("movie.genres").alias("genres_raw"),
        col("movie.spoken_languages").alias("spoken_languages_raw"),
        col("movie.production_countries").alias("production_countries_raw"),
        col("movie.production_companies").alias("production_companies_raw"),

        col("movie.budget").cast("double").alias("budget"),
        col("movie.revenue").cast("double").alias("revenue"),
        col("movie.runtime").cast("double").alias("runtime"),

        col("movie.vote_count").cast("int").alias("vote_count"),
        col("movie.vote_average").cast("double").alias("vote_average"),
        col("movie.popularity").cast("double").alias("popularity"),

        col("movie.overview"),
        col("movie.tagline"),
        col("movie.poster_path"),
        col("movie.status"),

        col("credits.cast").alias("cast_arr"),
        col("credits.crew").alias("crew_arr")
    )

    # -------------------------
    # TYPE CONVERSION
    # -------------------------
    df = df.withColumn("release_date", col("release_date").cast("date"))

    # -------------------------
    # FEATURE EXTRACTION
    # -------------------------
    df = (
        df.withColumn("genres", concat_ws("|", expr("transform(genres_raw, x -> x.name)")))
          .withColumn("spoken_languages", concat_ws("|", expr("transform(spoken_languages_raw, x -> x.name)")))
          .withColumn("production_countries", concat_ws("|", expr("transform(production_countries_raw, x -> x.name)")))
          .withColumn("production_companies", concat_ws("|", expr("transform(production_companies_raw, x -> x.name)")))
    )

    # Director
    df = df.withColumn(
        "director",
        expr("""
            CASE 
                WHEN size(filter(crew_arr, x -> x.job = 'Director')) > 0 
                THEN filter(crew_arr, x -> x.job = 'Director')[0].name
                ELSE NULL
            END
        """)
    )

    # Cast
    df = df.withColumn(
        "cast",
        concat_ws("|", expr("transform(slice(cast_arr, 1, 10), x -> x.name)"))
    )

    df = df.withColumn("cast_size", size("cast_arr"))
    df = df.withColumn("crew_size", size("crew_arr"))

    # -------------------------
    # DATA CLEANING
    # -------------------------
    df = _replace_empty_with_null(df)

    df = df.replace(0, None, subset=["budget", "revenue", "runtime"])
    df = df.replace("No Data", None, subset=["overview", "tagline"])

    df = df.withColumn("budget_musd", col("budget") / 1_000_000)
    df = df.withColumn("revenue_musd", col("revenue") / 1_000_000)

    # -------------------------
    # FILTER VALID RECORDS
    # -------------------------
    df = df.filter(col("status") == "Released").drop("status")
    df = df.filter(col("id").isNotNull() & col("title").isNotNull())
    df = df.dropDuplicates(["id"])

    # -------------------------
    # NON-NULL FILTER (optimized)
    # -------------------------
    important_cols = [
        "id", "title", "budget_musd",
        "revenue_musd", "vote_average", "popularity"
    ]

    non_null_count = sum(
        [when(col(c).isNotNull(), 1).otherwise(0) for c in important_cols]
    )

    df = df.withColumn("non_null_count", non_null_count) \
           .filter(col("non_null_count") >= 4) \
           .drop("non_null_count")

    # -------------------------
    # DATA VALIDATION (FINAL)
    # -------------------------
    df = df.filter(
        (col("budget_musd").isNull() | (col("budget_musd") >= 0)) &
        (col("revenue_musd").isNull() | (col("revenue_musd") >= 0)) &
        (col("vote_average").isNull() | col("vote_average").between(0, 10)) &
        (col("popularity").isNull() | (col("popularity") >= 0))
    )

    # -------------------------
    # FINAL VALIDATION
    # -------------------------
    if df.rdd.isEmpty():
        raise ValueError("Silver transformation resulted in empty dataset")

    # -------------------------
    # DROP UNUSED
    # -------------------------
    df = df.drop(
        "genres_raw",
        "spoken_languages_raw",
        "production_countries_raw",
        "production_companies_raw",
        "cast_arr",
        "crew_arr"
    )

    # -------------------------
    # REORDER COLUMNS
    # -------------------------
    columns_order = [
        "id", "title", "tagline", "release_date", "genres",
        "belongs_to_collection", "original_language",
        "budget_musd", "revenue_musd",
        "production_companies", "production_countries",
        "vote_count", "vote_average", "popularity",
        "runtime", "overview", "spoken_languages",
        "poster_path", "cast", "cast_size", "director", "crew_size"
    ]

    df = df.select(*[c for c in columns_order if c in df.columns])

    # -------------------------
    # SAVE
    # -------------------------
    output_path = "data/silver/movies"
    os.makedirs("data/silver", exist_ok=True)

    df.write.mode("overwrite").parquet(output_path)

    logger.info("========== SILVER LAYER COMPLETED SUCCESSFULLY ==========")