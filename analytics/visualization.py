import os
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.sql.functions import col
from utils.logger import setup_logger

logger = setup_logger()


def run_visualizations(spark):
    logger.info("========== VISUALIZATION STARTED ==========")

    input_path = "data/silver/movies"

    if not os.path.exists(input_path):
        raise ValueError("Silver data not found — run pipeline first")

    df = spark.read.parquet(input_path)

    # Validation
    if df.rdd.isEmpty():
        raise ValueError("Visualization failed: dataset is empty")

    logger.info("Reading full dataset (no sampling)")
    pdf = df.toPandas()

    # Fix: ensure datetime format for release_date
    pdf["release_date"] = pd.to_datetime(pdf["release_date"], errors="coerce")

    os.makedirs("outputs", exist_ok=True)

    # 1. Revenue vs Budget
    logger.info("Plotting Revenue vs Budget")

    plt.figure(figsize=(10, 6))
    plt.scatter(pdf["budget_musd"], pdf["revenue_musd"], alpha=0.7)

    z = np.polyfit(pdf["budget_musd"], pdf["revenue_musd"], 1)
    p = np.poly1d(z)
    plt.plot(pdf["budget_musd"], p(pdf["budget_musd"]))

    plt.xlabel("Budget (Million USD)")
    plt.ylabel("Revenue (Million USD)")
    plt.title(
        "Revenue vs Budget\n"
        "Insight: Higher budgets tend to generate higher revenue, "
        "but variability increases indicating financial risk"
    )

    plt.grid(True)
    plt.tight_layout()
    plt.savefig("outputs/revenue_vs_budget.png")
    plt.close()

    # 2. ROI Distribution
    logger.info("Plotting ROI Distribution")

    roi = pdf["revenue_musd"] / pdf["budget_musd"]
    roi = roi.replace([np.inf, -np.inf], np.nan).dropna()

    plt.figure(figsize=(10, 6))
    plt.hist(roi, bins=10)

    plt.xlabel("ROI")
    plt.ylabel("Frequency")
    plt.title(
        "ROI Distribution\n"
        "Insight: Most movies cluster around moderate ROI, "
        "with a few high-performing outliers"
    )

    plt.grid(True)
    plt.tight_layout()
    plt.savefig("outputs/roi_distribution.png")
    plt.close()

    # 3. Popularity vs Rating
    logger.info("Plotting Popularity vs Rating")

    plt.figure(figsize=(10, 6))
    plt.scatter(pdf["vote_average"], pdf["popularity"], alpha=0.7)

    plt.xlabel("Rating")
    plt.ylabel("Popularity")
    plt.title(
        "Popularity vs Rating\n"
        "Insight: Higher-rated movies tend to be more popular, "
        "though the relationship is not strictly linear"
    )

    plt.grid(True)
    plt.tight_layout()
    plt.savefig("outputs/popularity_vs_rating.png")
    plt.close()

    # 4. Yearly Revenue Trend
    logger.info("Plotting Yearly Revenue Trend")

    pdf["year"] = pdf["release_date"].dt.year
    yearly = pdf.groupby("year")["revenue_musd"].sum()

    plt.figure(figsize=(10, 6))
    yearly.plot()

    plt.xlabel("Year")
    plt.ylabel("Total Revenue (Million USD)")
    plt.title(
        "Yearly Revenue Trend\n"
        "Insight: Revenue fluctuates over time, reflecting variations "
        "in blockbuster releases and industry cycles"
    )

    plt.grid(True)
    plt.tight_layout()
    plt.savefig("outputs/yearly_revenue.png")
    plt.close()

    # 5. ROI by Genre
    logger.info("Plotting ROI by Genre")

    pdf["roi"] = pdf["revenue_musd"] / pdf["budget_musd"]

    genre_rows = []

    for _, row in pdf.iterrows():
        if isinstance(row["genres"], str):
            for g in row["genres"].split("|"):
                genre_rows.append((g, row["roi"]))

    genre_df = pd.DataFrame(genre_rows, columns=["genre", "roi"])
    genre_avg = genre_df.groupby("genre")["roi"].mean().sort_values(ascending=False)

    plt.figure(figsize=(10, 6))
    genre_avg.head(10).plot(kind="bar")

    plt.xlabel("Genre")
    plt.ylabel("Average ROI")
    plt.title(
        "Top Genres by ROI\n"
        "Insight: Certain genres consistently deliver higher returns "
        "than others"
    )

    plt.xticks(rotation=45)
    plt.grid(True)
    plt.tight_layout()
    plt.savefig("outputs/roi_by_genre.png")
    plt.close()

    # 6. Franchise vs Standalone
    logger.info("Plotting Franchise vs Standalone")

    pdf["is_franchise"] = pdf["belongs_to_collection"].notna()
    franchise_avg = pdf.groupby("is_franchise")["revenue_musd"].mean()

    plt.figure(figsize=(10, 6))
    franchise_avg.plot(kind="bar")

    plt.xlabel("Is Franchise")
    plt.ylabel("Average Revenue (Million USD)")
    plt.title(
        "Franchise vs Standalone Revenue\n"
        "Insight: Franchise movies tend to generate higher average revenue "
        "compared to standalone films"
    )

    plt.xticks(rotation=0)
    plt.grid(True)
    plt.tight_layout()
    plt.savefig("outputs/franchise_vs_standalone.png")
    plt.close()

    logger.info("========== VISUALIZATION COMPLETED SUCCESSFULLY ==========")