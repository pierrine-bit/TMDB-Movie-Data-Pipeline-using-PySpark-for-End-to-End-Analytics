
# TMDB Movie Data Pipeline using PySpark for End-to-End Analytics

### A Modular Data Engineering Workflow using Bronze–Silver–Gold Architecture

---

## 1. Overview

In this project, I built an end-to-end data engineering pipeline that ingests movie data from the TMDB API and transforms it into structured datasets for analysis and insight generation.

I chose to use the **Bronze–Silver–Gold architecture** because it clearly separates raw data, cleaned data, and analytical outputs. This made the pipeline easier to debug, extend, and maintain throughout development.

---

## 2. Tools & Technologies

* Python 3.12
* PySpark (distributed data processing)
* Pandas (used only for visualization)
* Matplotlib (data visualization)
* TMDB API (data source)
* Parquet (efficient columnar storage format)
* Pytest (pipeline testing)
* Logging (pipeline monitoring and debugging)

---

## 3. Scope

The pipeline covers:

* API-based data ingestion  
* Data cleaning and structuring  
* KPI computation (profit and ROI)  
* Analytical queries (actors, directors, franchises)  
* Visualization of financial and performance trends  

---

## 4. Architecture

```

TMDB API → Bronze → Silver → Gold → Analytics & Visualization

```

Each layer represents a stage of refinement, moving from raw API data to structured, analysis-ready data, and finally to business insights.

---

## 5. Pipeline Execution

I orchestrated the pipeline through a central script that runs all stages sequentially:

1. Ingestion (Bronze)  
2. Transformation (Silver)  
3. KPI Computation (Gold)  
4. Analytics  
5. Visualization  

At each stage, I added validation checks and logging to detect and trace issues effectively.

---

## 6. Implementation

### Bronze Layer

In the Bronze layer, I fetch movie data from the TMDB API using parallel requests and a retry mechanism. This improves reliability when some API calls fail temporarily.

The raw responses are stored as JSON files so that the original data is preserved and reusable.

---

### Silver Layer

In the Silver layer, I prepared the data for analysis by:

* Flattening nested JSON structures  
* Extracting key fields (genres, cast, director)  
* Converting data types (dates and numeric values)  
* Handling missing and zero values  
* Removing duplicates and incomplete records  

This step handled most of the complexity of working with API data.

---

### Gold Layer

In the Gold layer, I computed business-level metrics:

* **Profit = Revenue − Budget**  
* **ROI = Revenue / Budget**  

I computed ROI only for movies with valid budgets to avoid incorrect values.

I also used a UDF to classify movies into:

* Hit  
* Average  
* Flop  

Additionally, I generated ranked datasets (Top-N) for:

* Revenue  
* Profit  
* ROI  
* Ratings  
* Popularity  

I also computed aggregated metrics for:

* Directors (number of movies, total revenue, average rating)  
* Franchises (movie count, total revenue, average budget, average rating)  

---

## 7. Analytics

In the analytics stage, I implemented queries to answer business questions:

* Performance of actors such as Bruce Willis  
* Best-rated Science Fiction and Action movies featuring Bruce Willis  
* Collaborations between Quentin Tarantino and Uma Thurman  
* Comparison between franchise and standalone movies  
* Identification of top-performing directors and franchises  

These queries helped convert processed data into actionable insights.

---
## 8. Visualization

### Revenue vs Budget

![Revenue vs Budget](docs/images/revenue_vs_budget.png)

Higher budgets generally lead to higher revenue, but variability increases, indicating higher financial risk.

---

### ROI by Genre

![ROI by Genre](docs/images/roi_by_genre.png)

ROI varies across genres, showing differences in profitability.

---

### Popularity vs Rating

![Popularity vs Rating](docs/images/popularity_vs_rating.png)

There is a positive relationship between rating and popularity, although it is not strictly linear.

---

### Yearly Revenue Trend

![Yearly Revenue](docs/images/yearly_revenue.png)

Revenue fluctuates over time, reflecting variations in movie performance.

---

### ROI Distribution

![ROI Distribution](docs/images/roi_distribution.png)

ROI distribution highlights variability in profitability, with most movies clustered around moderate returns and a few outliers achieving very high ROI.


### Franchise vs Standalone Comparison

![Franchise vs Standalone](docs/images/franchise_vs_standalone.png)

Franchise movies tend to generate higher total revenue compared to standalone films, though profitability varies depending on budget and execution.

## 9. Observations

* High investment does not always guarantee high return  
* Profitability varies more than revenue  
* Ratings influence popularity but are not the only factor  
* Some genres are more financially efficient  
* Franchise movies tend to generate higher revenue  
* Moderate-budget movies can sometimes achieve higher ROI  

---

## 10. Issues Encountered

During development, I encountered several challenges:

* Handling nested JSON structures  
* Managing missing and zero values  
* Spark compatibility issues with Python 3.12  
* Synchronization issues due to Spark’s asynchronous writes  

These challenges highlighted the importance of validation and robust data cleaning.

---

## 11. Conclusion

This project demonstrates a complete data engineering workflow, from ingestion to insight generation. Using PySpark allowed me to design a scalable pipeline, while the layered architecture improved maintainability. Overall, this project reflects practical data engineering skills applicable to real-world systems.

