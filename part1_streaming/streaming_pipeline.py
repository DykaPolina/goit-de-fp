"""Частина 1. End-to-End Streaming Pipeline.

MySQL athlete_bio (static) ─┐
                            ├─ join за athlete_id ─> avg(height, weight) за sport, medal, sex, country_noc
Kafka athlete_event_results ┘      (stateful streaming aggregation, outputMode update)
                                   └─ foreachBatch ─┬─> Kafka-топік athlete_enriched_avg
                                                    └─> MySQL olympic_dataset.athlete_enriched_avg

Перед запуском: load_mysql.py, create_topics.py, потім events_to_kafka.py (заповнює вхідний топік).
"""
import os
import shutil
import sys

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from configs import (
    BIO_TABLE, EVENTS_TOPIC, OUTPUT_TABLE, OUTPUT_TOPIC,
    get_spark, jdbc_options, spark_kafka_options,
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CHECKPOINT_DIR = os.path.join(BASE_DIR, "checkpoints", "athlete_enriched_avg")
MAX_OFFSETS_PER_TRIGGER = 100_000  # 4 мікробатчі на весь топік (~317 тис. повідомлень)

# --reset: прочитати топік з початку (видаляє checkpoint)
if "--reset" in sys.argv:
    shutil.rmtree(CHECKPOINT_DIR, ignore_errors=True)

spark = get_spark("polina_dyka_fp_streaming")

# ---------- Етап 1: зчитування фізичних показників атлетів з MySQL athlete_bio ----------
bio_raw = (
    spark.read.format("jdbc").options(**jdbc_options)
    .option("dbtable", BIO_TABLE)
    .load()
)

# ---------- Етап 2: фільтрація — зріст і вага мають бути непорожніми числами ----------
# У таблиці обидві колонки TEXT: порожні значення (NULL) і діапазони ваги на кшталт '80-82'.
# try_cast повертає NULL для всього, що не є числом (звичайний cast у Spark 4 з ANSI впав би).
# Додатково відкидається вага понад MAX_WEIGHT_KG: у версії таблиці з бази курсу діапазони
# записані без дефіса ('58-60' -> '5860') і формально є числами. Реальна вага в даних ≤ 198 кг.
MAX_WEIGHT_KG = 250
bio = (
    bio_raw.select(
        "athlete_id",
        "sex",
        "country_noc",  # країна походження атлета (з біографічних даних)
        F.expr("try_cast(height AS DOUBLE)").alias("height"),
        F.expr("try_cast(weight AS DOUBLE)").alias("weight"),
    )
    .where(
        F.col("athlete_id").isNotNull()
        & F.col("height").isNotNull() & ~F.isnan("height")
        & F.col("weight").isNotNull() & ~F.isnan("weight")
        & (F.col("weight") <= MAX_WEIGHT_KG)
    )
    .cache()
)
print(f"athlete_bio: {bio_raw.count()} rows, after height/weight filter: {bio.count()}")

# ---------- Етап 3: зчитування результатів змагань з Kafka-топіку ----------
event_schema = StructType([
    StructField("edition", StringType()),
    StructField("edition_id", IntegerType()),
    StructField("country_noc", StringType()),
    StructField("sport", StringType()),
    StructField("event", StringType()),
    StructField("result_id", LongType()),
    StructField("athlete", StringType()),
    StructField("athlete_id", IntegerType()),
    StructField("pos", StringType()),
    StructField("medal", StringType()),
    StructField("isTeamSport", StringType()),
])

# JSON з value -> окремі колонки (кожне поле JSON стає колонкою датафрейму)
events = (
    spark.readStream.format("kafka")
    .options(**spark_kafka_options)
    .option("subscribe", EVENTS_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
    .option("failOnDataLoss", "false")
    .load()
    .select(F.from_json(F.col("value").cast("string"), event_schema).alias("e"))
    .select("e.*")
)

# ---------- Етап 4: join результатів змагань з біологічними даними за athlete_id ----------
# country_noc є в обох таблицях: беремо країну з athlete_bio (feature «країна походження»),
# а колонку з результатів змагань відкидаємо, щоб не було неоднозначності.
enriched = events.drop("country_noc").join(F.broadcast(bio), on="athlete_id", how="inner")

# ---------- Етап 5: середній зріст і вага за sport, medal (або її відсутністю), sex, country_noc ----------
# medal = NULL — виступ без медалі; groupBy тримає його окремою групою («відсутність медалі»).
# timestamp — момент, коли зроблено розрахунок (час обробки мікробатчу).
avg_stats = (
    enriched.groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        F.round(F.avg("height"), 2).alias("avg_height"),
        F.round(F.avg("weight"), 2).alias("avg_weight"),
    )
    .withColumn("timestamp", F.current_timestamp())
)


# ---------- Етап 6: стрим даних через foreachBatch ----------
def foreach_batch_function(batch_df, batch_id):
    batch_df = batch_df.persist()
    rows = batch_df.count()
    print(f"\n=== Batch {batch_id}: {rows} updated groups ===")
    if rows == 0:
        batch_df.unpersist()
        return
    batch_df.orderBy("sport", "medal", "sex", "country_noc").show(10, truncate=False)

    # Етап 6.а): запис у вихідний Kafka-топік (JSON, ключ — комбінація групи).
    # ignoreNullFields=false: інакше to_json викинув би поле medal для груп без медалі.
    (
        batch_df.select(
            F.concat_ws("|", "sport", F.coalesce("medal", F.lit("no_medal")), "sex", "country_noc").alias("key"),
            F.to_json(F.struct(*batch_df.columns), {"ignoreNullFields": "false"}).alias("value"),
        )
        .write.format("kafka")
        .options(**spark_kafka_options)
        .option("topic", OUTPUT_TOPIC)
        .save()
    )

    # Етап 6.b): запис у базу даних MySQL (append: кожен батч додає оновлені середні з новим timestamp)
    (
        batch_df.write.format("jdbc")
        .options(**jdbc_options)
        .option("dbtable", OUTPUT_TABLE)
        .mode("append")
        .save()
    )
    batch_df.unpersist()


# outputMode("update"): у кожен мікробатч потрапляють лише групи, середні яких змінились.
query = (
    avg_stats.writeStream
    .foreachBatch(foreach_batch_function)
    .outputMode("update")
    .option("checkpointLocation", CHECKPOINT_DIR)
    .trigger(processingTime="10 seconds")
    .start()
)

print(f"Reading '{EVENTS_TOPIC}', writing to topic '{OUTPUT_TOPIC}' and table '{OUTPUT_TABLE}'. Ctrl+C to stop.")
try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nStopping...")
finally:
    query.stop()
    spark.stop()
