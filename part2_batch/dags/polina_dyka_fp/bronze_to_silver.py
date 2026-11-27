"""Bronze -> Silver.

Для кожної таблиці: читає bronze/{table}, чистить усі текстові колонки (clean_text як UDF),
прибирає дублікати рядків і записує в silver/{table}.
"""
import os
import re

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

ROOT = os.getenv("DATA_LAKE_ROOT", ".")
TABLES = ["athlete_bio", "athlete_event_results"]
NUMERIC_COLUMNS = {"athlete_bio": ["height", "weight"]}


def clean_text(text):
    # Функція із завдання. NULL лишаємо NULL: інакше str(None) перетворився б на рядок 'None'.
    if text is None:
        return None
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))


clean_text_udf = udf(clean_text, StringType())


def main():
    spark = SparkSession.builder.appName("polina_dyka_fp_bronze_to_silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")  # щоб df.show() не губився серед INFO-логів у task-run

    for table in TABLES:
        df = spark.read.parquet(os.path.join(ROOT, "bronze", table))
        rows_before = df.count()

        # height / weight за змістом числові, але через значення-діапазони ('80-82') Spark
        # прочитав weight як рядок. clean_text прибрав би дефіс і зробив з '80-82' число 8082,
        # тому спершу приводимо їх до DOUBLE: усе, що не є числом, стає NULL.
        for col_name in NUMERIC_COLUMNS.get(table, []):
            df = df.withColumn(col_name, F.expr(f"try_cast({col_name} AS DOUBLE)"))

        # чистка всіх текстових колонок
        text_columns = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
        for col_name in text_columns:
            df = df.withColumn(col_name, clean_text_udf(df[col_name]))

        # дедублікація рядків (після чистки: рядки, що відрізнялись лише «сміттям», теж зливаються)
        df = df.dropDuplicates()

        output_path = os.path.join(ROOT, "silver", table)
        df.write.mode("overwrite").parquet(output_path)

        result = spark.read.parquet(output_path)
        print(f"{table}: cleaned columns {text_columns}; rows {rows_before} -> {result.count()} after dedup")
        result.show()

    spark.stop()


if __name__ == "__main__":
    main()
