"""Етап 3 (перша половина): MySQL athlete_event_results -> Kafka-топік athlete_event_results.

Кожен рядок таблиці стає одним JSON-повідомленням, ключ — athlete_id.
Це batch-запис (spark.write), його запускають один раз перед streaming_pipeline.py.
"""
from pyspark.sql import functions as F

from configs import EVENTS_TABLE, EVENTS_TOPIC, get_spark, jdbc_options, spark_kafka_options

spark = get_spark("polina_dyka_fp_events_to_kafka")

# Етап 3: читання результатів змагань з MySQL.
# Читаємо паралельно: 8 діапазонів за result_id замість одного запиту на ~317 тис. рядків.
bounds = (
    spark.read.format("jdbc").options(**jdbc_options)
    .option("query", f"SELECT MIN(result_id) AS lo, MAX(result_id) AS hi FROM {EVENTS_TABLE}")
    .load()
    .first()
)
events = (
    spark.read.format("jdbc").options(**jdbc_options)
    .option("dbtable", EVENTS_TABLE)
    .option("partitionColumn", "result_id")
    .option("lowerBound", bounds["lo"])
    .option("upperBound", bounds["hi"] + 1)
    .option("numPartitions", 8)
    .load()
    .persist()
)
events.printSchema()
total = events.count()  # заодно матеріалізує кеш, щоб MySQL не читати двічі

# Етап 3: запис у Kafka-топік athlete_event_results (усі поля -> JSON у value)
(
    events.select(
        F.col("athlete_id").cast("string").alias("key"),
        # ignoreNullFields=false: поле medal = null (без медалі) лишається в JSON
        F.to_json(F.struct(*events.columns), {"ignoreNullFields": "false"}).alias("value"),
    )
    .write.format("kafka")
    .options(**spark_kafka_options)
    .option("topic", EVENTS_TOPIC)
    .save()
)

print(f"Written {total} rows from {EVENTS_TABLE} to topic '{EVENTS_TOPIC}'.")
spark.stop()
