import sys
import os
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dotenv import load_dotenv
import requests

# Ensure project root is in path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from utils.logger import setup_logger

logger = setup_logger()

# =========================
# LOAD ENV VARIABLES
# =========================
load_dotenv()
API_KEY = os.getenv("TMDB_API_KEY")

BASE_URL = "https://api.themoviedb.org/3"


# =========================
# API FETCH WITH RETRY
# =========================
def fetch_with_retry(url, params, retries=3, delay=2):
    for attempt in range(retries):
        try:
            logger.info(f"Fetching: {url}")

            response = requests.get(url, params=params, timeout=10)
            response.raise_for_status()

            return response.json()

        except requests.exceptions.Timeout:
            logger.warning(f"Timeout (attempt {attempt + 1}) → {url}")

        except requests.exceptions.HTTPError as e:
            logger.warning(f"HTTP error → {url}: {e}")
            break

        except requests.exceptions.RequestException as e:
            logger.warning(f"Request error (attempt {attempt + 1}) → {url}: {e}")

        time.sleep(delay * (attempt + 1))

    logger.error(f"All retries failed → {url}")
    return None


# =========================
# FETCH SINGLE MOVIE
# =========================
def fetch_movie_bundle(movie_id):
    params = {"api_key": API_KEY}

    details_url = f"{BASE_URL}/movie/{movie_id}"
    credits_url = f"{BASE_URL}/movie/{movie_id}/credits"

    details = fetch_with_retry(details_url, params)
    credits = fetch_with_retry(credits_url, params)

    if details and credits:
        return {
            "movie": details,
            "credits": credits,
            "fetched_at": int(time.time())
        }

    logger.warning(f"Incomplete data for movie_id={movie_id}")
    return None


# =========================
# LOAD EXISTING DATA
# =========================
def _load_existing_records(path):
    records = []
    ids = set()

    if not os.path.exists(path):
        return records, ids

    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            try:
                record = json.loads(line)
                records.append(record)
                ids.add(record["movie"]["id"])
            except (json.JSONDecodeError, KeyError):
                logger.warning("Skipping corrupted record")

    return records, ids


# =========================
# MAIN INGESTION
# =========================
def fetch_and_store_raw():

    logger.info("========== INGESTION STARTED ==========")

    if not API_KEY:
        raise ValueError("TMDB_API_KEY not found in environment variables")

    movie_ids = [
        299534, 19995, 140607, 299536, 597,
        135397, 420818, 24428, 168259, 99861,
        284054, 12445, 181808, 330457, 351286,
        109445, 321612, 260513
    ]

    os.makedirs("data/bronze", exist_ok=True)
    output_path = "data/bronze/movies.json"

    # -------------------------
    # LOAD EXISTING DATA
    # -------------------------
    existing_records, existing_ids = _load_existing_records(output_path)
    logger.info(f"Existing records: {len(existing_ids)}")

    results = []

    # -------------------------
    # PARALLEL FETCH
    # -------------------------
    logger.info("Starting parallel API requests")

    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = {
            executor.submit(fetch_movie_bundle, mid): mid
            for mid in movie_ids if mid not in existing_ids
        }

        for future in as_completed(futures):
            movie_id = futures[future]

            try:
                result = future.result()

                if result:
                    results.append(result)
                    logger.info(f"Fetched movie_id={movie_id}")
                else:
                    logger.warning(f"Skipped movie_id={movie_id}")

            except Exception as e:
                logger.error(f"Error processing movie_id={movie_id}: {e}")

    # -------------------------
    # VALIDATION
    # -------------------------
    total_records = len(existing_records) + len(results)

    if total_records == 0:
        raise ValueError("No data fetched — check API key or network")

    if len(results) < len(movie_ids) / 2 and len(existing_records) == 0:
        logger.warning("Low number of records fetched — possible API issue")

    # -------------------------
    # MERGE + SAFE WRITE
    # -------------------------
    logger.info("Writing Bronze layer")

    new_records = [
        r for r in results
        if r["movie"]["id"] not in existing_ids
    ]

    all_records = existing_records + new_records

    temp_path = output_path + ".tmp"

    try:
        with open(temp_path, "w", encoding="utf-8") as f:
            for record in all_records:
                f.write(json.dumps(record) + "\n")

        os.replace(temp_path, output_path)

    except Exception as e:
        logger.error(f"Failed to write Bronze data: {e}")
        raise

    logger.info(f"Saved {len(new_records)} new records (total: {len(all_records)})")
    logger.info("========== INGESTION COMPLETED ==========")