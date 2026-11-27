"""Підготовка локальної MySQL: завантажує athlete_bio.csv і athlete_event_results.csv з FTP
й записує їх у olympic_dataset.athlete_bio / olympic_dataset.athlete_event_results.

Колонки зберігаються як TEXT (крім ідентифікаторів), як у базі курсу: тому зріст і вага
приходять рядками й етап 2 у streaming_pipeline.py має що фільтрувати.
Запускається один раз після `docker compose up`.
"""
import os

import requests
from pyspark.sql import functions as F

from configs import BIO_TABLE, EVENTS_TABLE, get_spark, jdbc_options

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
FTP_URL = "https://ftp.goit.study/neoversity/"

# колонки-ідентифікатори з числовим типом; решта — TEXT
ID_COLUMNS = {
    BIO_TABLE: {"athlete_id": "int"},
    EVENTS_TABLE: {"edition_id": "int", "result_id": "bigint", "athlete_id": "int"},
}


def download(table):
    os.makedirs(DATA_DIR, exist_ok=True)
    path = os.path.join(DATA_DIR, f"{table}.csv")
    url = f"{FTP_URL}{table}.csv"
    print(f"Downloading {url}")
    response = requests.get(url, timeout=300)
    response.raise_for_status()
    with open(path, "wb") as f:
        f.write(response.content)
    return path


spark = get_spark("polina_dyka_fp_load_mysql")

for table in (BIO_TABLE, EVENTS_TABLE):
    df = (
        spark.read
        .option("header", True)
        .option("multiLine", True)  # у description є переноси рядків у лапках
        .option("escape", '"')
        .csv(download(table))
    )
    df = df.toDF(*[c.lstrip("﻿").strip() for c in df.columns])  # UTF-8 BOM у першій колонці
    for col, sql_type in ID_COLUMNS[table].items():
        df = df.withColumn(col, F.col(col).cast(sql_type))

    (
        df.write.format("jdbc").options(**jdbc_options)
        .option("url", jdbc_options["url"] + "?rewriteBatchedStatements=true")
        .option("dbtable", table)
        .option("batchsize", 10_000)
        .mode("overwrite")
        .save()
    )
    print(f"{table}: {df.count()} rows written to MySQL")

spark.stop()
