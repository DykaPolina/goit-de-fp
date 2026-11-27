"""Landing -> Bronze.

1. Завантажує athlete_bio.csv і athlete_event_results.csv з FTP-сервера в landing/ (оригінальний csv).
2. Spark читає csv і зберігає його у форматі parquet у bronze/{table}.

Корінь data lake задає змінна DATA_LAKE_ROOT (за замовчуванням — поточна тека).
"""
import os

import requests
from pyspark.sql import SparkSession

ROOT = os.getenv("DATA_LAKE_ROOT", ".")
LANDING_DIR = os.path.join(ROOT, "landing")
TABLES = ["athlete_bio", "athlete_event_results"]


def download_data(local_file_path):
    """Функція із завдання; файл зберігається в landing/<table>.csv."""
    url = "https://ftp.goit.study/neoversity/"
    downloading_url = url + local_file_path + ".csv"
    print(f"Downloading from {downloading_url}")
    response = requests.get(downloading_url, timeout=300)

    # Check if the request was successful (status code 200)
    if response.status_code == 200:
        target = os.path.join(LANDING_DIR, local_file_path + ".csv")
        # Open the local file in write-binary mode and write the content of the response to it
        with open(target, "wb") as file:
            file.write(response.content)
        print(f"File downloaded successfully and saved as {target}")
    else:
        exit(f"Failed to download the file. Status code: {response.status_code}")


def main():
    os.makedirs(LANDING_DIR, exist_ok=True)
    spark = SparkSession.builder.appName("polina_dyka_fp_landing_to_bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")  # щоб df.show() не губився серед INFO-логів у task-run

    for table in TABLES:
        download_data(table)

        # multiLine: у description трапляються переноси рядків усередині лапок;
        # escape='"': подвоєні лапки всередині поля ("" -> ")
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .option("multiLine", True)
            .option("escape", '"')
            .csv(os.path.join(LANDING_DIR, table + ".csv"))
        )
        # athlete_event_results.csv починається з UTF-8 BOM: прибираємо його з назви першої колонки
        df = df.toDF(*[c.lstrip("﻿").strip() for c in df.columns])

        output_path = os.path.join(ROOT, "bronze", table)
        df.write.mode("overwrite").parquet(output_path)
        print(f"Saved {table} to {output_path}")

        # фінальний DataFrame цієї job (для скриншоту з логів Airflow)
        spark.read.parquet(output_path).show()

    spark.stop()


if __name__ == "__main__":
    main()
