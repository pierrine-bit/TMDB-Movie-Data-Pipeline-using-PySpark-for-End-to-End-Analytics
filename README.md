

# TMDB Movie Data Pipeline using PySpark for End-to-End Analytics

## Overview

This project implements a batch data pipeline that ingests movie data from the TMDB API, processes it using PySpark, and produces curated datasets, KPIs, and analytical outputs.

The pipeline follows a layered architecture (Bronze → Silver → Gold) to ensure data quality, traceability, and clear separation of concerns.


## Architecture

```
TMDB API → Bronze → Silver → Gold → Analytics → Visualization
```

* **Bronze**: raw API responses (JSON, append-safe)
* **Silver**: cleaned, typed, structured dataset
* **Gold**: KPIs and ranked outputs
* **Analytics**: query-specific datasets
* **Visualization**: plots for interpretation


## Tech Stack

* Python 3.10+
* PySpark
* Pandas (for visualization)
* Matplotlib
* Requests
* python-dotenv
* Pytest


## Project Structure

```
TMDB_Movie_Data_Analysis/
├── ingestion/        # API ingestion (Bronze layer)
├── processing/       # Transformations (Silver & Gold)
├── analytics/        # Queries and visualizations
├── pipelines/        # Pipeline orchestration (entry point)
├── utils/            # Logging, UDFs, helpers
├── docs/
│   └── images/       # Sample plots (committed)
├── data/             # Data layers (ignored)
├── outputs/          # Generated plots (ignored)
├── logs/             # Logs (ignored)
├── tests/            # Pipeline tests
└── requirements.txt
```


## Pipeline

### Ingestion (Bronze)

* Parallel API requests using thread pool
* Retry logic for network robustness
* Idempotent ingestion (merge-based, no duplicates or data loss)
* Atomic writes to prevent partial file corruption
* Stored as line-delimited JSON (append-friendly format)


### Silver Layer

* Flattens nested JSON structures
* Extracts key features (genres, cast, director)
* Converts data types and standardizes units (budget/revenue in million USD)
* Handles missing values and removes duplicates
* Filters to released movies only
* Enforces minimum data completeness threshold


### Gold Layer

* profit = revenue − budget
* ROI = revenue / budget
* Ranking across revenue, profit, ROI, popularity, and rating
* Budget threshold applied for ROI calculations
* UDF used for performance classification (replaceable with native Spark)


### Analytics

* Actor-based filtering (e.g., Bruce Willis Sci-Fi/Action)
* Director-based filtering (e.g., Tarantino + Uma Thurman)
* Franchise vs standalone comparison
* Director and franchise performance metrics


### Visualization

* Revenue vs Budget
* ROI distribution
* Popularity vs Rating
* Yearly revenue trends
* ROI by genre
* Franchise vs standalone comparison

> Visualization uses sampled data for efficiency when converting to Pandas.


## Data Schema (Silver Layer)

Key fields:

* id (int)
* title (string)
* release_date (date)
* genres (string, pipe-separated)
* budget_musd (double)
* revenue_musd (double)
* vote_average (double)
* popularity (double)
* director (string)
* cast (string)


## Sample Outputs

### Revenue vs Budget

![Revenue vs Budget](docs/images/revenue_vs_budget.png)

### ROI by Genre

![ROI by Genre](docs/images/roi_by_genre.png)

### Popularity vs Rating

![Popularity vs Rating](docs/images/popularity_vs_rating.png)

### Yearly Revenue Trend

![Yearly Revenue](docs/images/yearly_revenue.png)

---

## Running

Install dependencies:

```
pip install -r requirements.txt
```

Set environment variable:

```
TMDB_API_KEY=your_key
```

Run pipeline:

```
python -m pipelines.run_pipeline
```

Run tests:

```
pytest
```

## Design Considerations

* Layered architecture separates ingestion, transformation, and analytics responsibilities
* PySpark enables scalable processing of semi-structured data
* JSON (Bronze) preserves raw data fidelity; Parquet (Silver/Gold) optimizes analytics
* Idempotent ingestion ensures safe repeated execution
* Atomic writes prevent partial or corrupted outputs
* Modular structure supports maintainability, testing, and extension
* Separation of raw and curated layers improves debuggability and reproducibility


## Data Quality

* Validation ensures non-empty datasets before processing
* Duplicate records removed at Silver layer
* Missing values handled and standardized
* Filtering ensures only valid (released) records are processed
* Minimum non-null threshold enforces dataset completeness


## Limitations

* Dataset limited to predefined TMDB movie IDs
* Runs locally (no distributed cluster or orchestration)
* Visualization uses sampled data (not full dataset)


## Notes

* Retry logic and idempotent ingestion improve pipeline reliability
* Layered design enforces separation of concerns
* UDF used for custom classification (can be replaced with native Spark for better performance)
* Designed as a batch pipeline; extensible to larger-scale or orchestrated workflows


## Summary

A modular PySpark pipeline demonstrating ingestion, transformation, aggregation, and analysis with a focus on data quality, idempotency, and maintainability.

