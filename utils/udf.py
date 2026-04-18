from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
import math


def performance_label(value):
    """
    Classify movie performance based on ROI.

    Categories:
    - Blockbuster: ROI >= 2
    - Hit: 1 <= ROI < 2
    - Average: 0 < ROI < 1
    - Flop: ROI <= 0
    - Unknown: Null or invalid values
    """

    try:
        if value is None:
            return "Unknown"

        # Handle NaN safely
        if isinstance(value, float) and math.isnan(value):
            return "Unknown"

        if value >= 2:
            return "Blockbuster"
        elif value >= 1:
            return "Hit"
        elif value > 0:
            return "Average"
        else:
            return "Flop"

    except Exception:
        return "Unknown"


# Register UDF
performance_udf = udf(performance_label, StringType())