import json
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType


TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", IntegerType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", StringType(), True),
])


def csv_row_to_json(line):
    """Convert a CSV row (transaction_id,user_id,amount,timestamp) into a JSON string."""
    parts = line.strip().split(",")
    if len(parts) < 4:
        return None

    event = {
        "transaction_id": int(parts[0]),
        "user_id": int(parts[1]),
        "amount": float(parts[2]),
        "timestamp": parts[3].strip(),
    }
    return json.dumps(event)