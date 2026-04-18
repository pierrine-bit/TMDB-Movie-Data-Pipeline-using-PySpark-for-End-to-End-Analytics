import sys
import os
import shutil
import time

# Add project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pipelines.run_pipeline import run_pipeline


def clean_output_dirs():
    """Remove previous outputs to ensure a fresh pipeline run."""
    for path in ["data/silver", "data/gold", "outputs"]:
        if os.path.exists(path):
            shutil.rmtree(path)


def _wait_for_path(path, timeout=15):
    """
    Wait until a path exists (handles Spark asynchronous writes).
    """
    start = time.time()

    while time.time() - start < timeout:
        if os.path.exists(path):
            return True
        time.sleep(1)

    return False


def test_pipeline_runs_successfully():
    """
    End-to-end test for the TMDB pipeline.

    Validates:
    - Silver layer creation
    - Gold KPI outputs
    - Analytics outputs
    - Visualization outputs
    """

    # Clean previous outputs
    clean_output_dirs()

    # Run pipeline
    run_pipeline()

    # -----------------------------
    # Validate Silver layer
    # -----------------------------
    assert _wait_for_path("data/silver/movies"), \
        "Silver layer was not created"

    silver_files = os.listdir("data/silver/movies")
    assert len(silver_files) > 0, \
        "Silver layer exists but is empty"

    # -----------------------------
    # Validate Gold KPIs
    # -----------------------------
    assert _wait_for_path("data/gold/kpis"), \
        "Gold KPI folder not created"

    kpi_dirs = os.listdir("data/gold/kpis")
    assert len(kpi_dirs) > 0, \
        "No KPI outputs generated"

    # -----------------------------
    # Validate Analytics outputs
    # -----------------------------
    assert _wait_for_path("data/gold/analytics"), \
        "Analytics layer not created"

    analytics_files = os.listdir("data/gold/analytics")
    assert len(analytics_files) > 0, \
        "Analytics outputs missing"

    # -----------------------------
    # Validate Visualization outputs
    # -----------------------------
    assert _wait_for_path("outputs"), \
        "Outputs folder not created"

    plot_files = [f for f in os.listdir("outputs") if f.endswith(".png")]
    assert len(plot_files) > 0, \
        "No visualization plots generated"