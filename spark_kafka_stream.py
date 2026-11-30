## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from utils.schema import TRANSACTION_SCHEMA


def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession
    spark = SparkSession.builder \
        .appName("KafkaSparkStreamingLab") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # TODO 3: Define Kafka connection parameters
    kafka_servers = "localhost:9092"
    topic = "transactions"

    # TODO 4: Read data from Kafka as a streaming DataFrame
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "latest") \
        .load()

    # TODO 5: Inspect the schema of the streaming DataFrame
    df.printSchema()

    # TODO 6: Convert the Kafka message value from bytes to string
    messages = df.select(
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value")
    )

    # Parse JSON and extract fields
    events = messages.select(from_json(col("value"), TRANSACTION_SCHEMA).alias("data")).select("data.*")

    high_value = events.filter(col("amount") > 200)

    # TODO 8: Write the streaming output
    query = high_value.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .start()

    # TODO 9: Keep the streaming query running
    try:
        query.awaitTermination()
    except (KeyboardInterrupt, Exception):
        pass

    # TODO 10: Gracefully stop the Spark session
    spark.stop()


if __name__ == "__main__":
    main()
