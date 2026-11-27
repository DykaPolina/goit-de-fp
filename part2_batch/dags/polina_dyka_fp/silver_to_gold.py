"""Silver -> Gold.

silver/athlete_bio + silver/athlete_event_results -> join за athlete_id ->
avg(height), avg(weight) для кожної комбінації sport, medal, sex, country_noc + timestamp -> gold/avg_stats.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = os.getenv("DATA_LAKE_ROOT", ".")
MAX_WEIGHT_KG = 250  # як у Частині 1: більші значення — не вага (напр. діапазон без роздільника)


def main():
    spark = SparkSession.builder.appName("polina_dyka_fp_silver_to_gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")  # щоб df.show() не губився серед INFO-логів у task-run

    bio = spark.read.parquet(os.path.join(ROOT, "silver", "athlete_bio"))
    events = spark.read.parquet(os.path.join(ROOT, "silver", "athlete_event_results"))

    # weight / height мають бути числовими. bronze_to_silver уже привів їх до DOUBLE;
    # try_cast тут — гарантія на випадок, якщо колонка прийде рядком: усе, що не є числом, стає NULL.
    # Фільтр той самий, що й на етапі 2 Частини 1: без NULL / NaN і вага не більше MAX_WEIGHT_KG.
    bio = (
        bio.select(
            "athlete_id",
            "sex",
            "country_noc",  # країна походження атлета — з біографічних даних
            F.expr("try_cast(height AS DOUBLE)").alias("height"),
            F.expr("try_cast(weight AS DOUBLE)").alias("weight"),
        )
        .where(
            F.col("height").isNotNull() & ~F.isnan("height")
            & F.col("weight").isNotNull() & ~F.isnan("weight")
            & (F.col("weight") <= MAX_WEIGHT_KG)
        )
    )

    # country_noc є в обох таблицях; беремо з athlete_bio, щоб після join не було двох колонок
    joined = events.drop("country_noc").join(bio, on="athlete_id", how="inner")

    # medal = NULL — виступ без медалі; це окрема група («відсутність медалі»)
    avg_stats = (
        joined.groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            F.round(F.avg("height"), 2).alias("avg_height"),
            F.round(F.avg("weight"), 2).alias("avg_weight"),
        )
        .withColumn("timestamp", F.current_timestamp())
    )

    output_path = os.path.join(ROOT, "gold", "avg_stats")
    avg_stats.write.mode("overwrite").parquet(output_path)

    result = spark.read.parquet(output_path)
    print(f"gold/avg_stats: {result.count()} rows")
    result.show(truncate=False)  # без обрізання, щоб timestamp було видно повністю

    spark.stop()


if __name__ == "__main__":
    main()
