# goit-de-fp — Фінальний проєкт

Дві частини: потоковий пайплайн (Spark Structured Streaming + Kafka + MySQL) і batch data lake (landing → bronze → silver → gold) з оркестрацією в Airflow.

Усе запускається **локально в Docker** (MySQL, Kafka, Airflow + Spark), як порадила менторка: так проєкт не залежить від доступів до серверів курсу. Дані для обох частин беруться з FTP курсу (`athlete_bio.csv`, `athlete_event_results.csv`).

```
fp/
├── part1_streaming/            Частина 1. End-to-End Streaming Pipeline
│   ├── docker-compose.yml      MySQL 8.0 (база olympic_dataset) + Kafka 3.9 (KRaft)
│   ├── configs.py              MySQL / Kafka / Spark налаштування (облікові дані — зі змінних оточення)
│   ├── load_mysql.py           завантажує csv з FTP у MySQL: athlete_bio, athlete_event_results
│   ├── create_topics.py        створює вхідний і вихідний топіки
│   ├── events_to_kafka.py      Етап 3: MySQL athlete_event_results -> Kafka
│   ├── streaming_pipeline.py   Етапи 1–6: стрим, join, агрегація, foreachBatch -> Kafka + MySQL
│   ├── output_consumer.py      друк вихідного Kafka-топіку (скриншот)
│   └── show_db_results.py      друк вихідної таблиці MySQL (скриншот)
├── part2_batch/                Частина 2. End-to-End Batch Data Lake
│   ├── dags/polina_dyka_fp/
│   │   ├── landing_to_bronze.py
│   │   ├── bronze_to_silver.py
│   │   ├── silver_to_gold.py
│   │   └── project_solution.py Airflow DAG (3 × SparkSubmitOperator)
│   ├── Dockerfile              Airflow 2.5.0 + Java 17 + PySpark 3.5 + spark provider
│   └── docker-compose.yaml     локальний Airflow (LocalExecutor), UI на :8081
├── .env.example                шаблон .env: MySQL (хост, порт, база, логін, паролі) і Kafka
├── requirements.txt            Python-залежності для Частини 1 (pyspark, kafka-python, ...)
├── .gitignore                  .env, .venv, дані, логи й checkpoints не потрапляють у git
└── screenshots/
```

## Частина 1. Streaming Pipeline

```
FTP csv ──load_mysql.py──> MySQL olympic_dataset.athlete_bio, olympic_dataset.athlete_event_results

MySQL athlete_event_results ──events_to_kafka.py──> Kafka athlete_event_results
                                                              │ readStream + from_json
MySQL athlete_bio ── фільтр height/weight ──── join за athlete_id
                                                              │ groupBy(sport, medal, sex, country_noc)
                                                              │ avg(height), avg(weight), timestamp
                                                       foreachBatch
                                          ┌───────────────────┴───────────────────┐
                           Kafka athlete_enriched_avg            MySQL olympic_dataset.athlete_enriched_avg
```

Брокер локальний і без автентифікації, тому топіки названо як в умові, без префіксів.

| Етап | Де в коді | Що зроблено |
|---|---|---|
| 1 | `streaming_pipeline.py`, «Етап 1» | `spark.read.format("jdbc")` з `olympic_dataset.athlete_bio`. JDBC-драйвер `mysql-connector-j-8.0.32` підтягується через `spark.jars.packages` |
| 2 | «Етап 2» | `height` і `weight` зберігаються як TEXT: порожні значення й діапазони ваги на кшталт `'80-82'`. `try_cast(... AS DOUBLE)` + `isNotNull` / `~isnan` лишає 104 151 зі 155 861 атлетів. Додатково відкидається вага > 250 кг: у версії таблиці з бази курсу діапазони записані без дефіса (`'58-60'` → `'5860'`) і формально є числами |
| 3 | `events_to_kafka.py` + «Етап 3» | Таблиця `athlete_event_results` (316 834 рядки) записується в топік `athlete_event_results` як JSON (ключ — `athlete_id`). Стрим читає топік з `earliest`, `from_json` за схемою розкладає кожне поле JSON в окрему колонку |
| 4 | «Етап 4» | `inner join` з `broadcast(bio)` за `athlete_id`. `country_noc` є в обох таблицях: береться з `athlete_bio` (країна походження атлета — біо-feature), колонка з результатів відкидається |
| 5 | «Етап 5» | `groupBy(sport, medal, sex, country_noc)` → `avg_height`, `avg_weight` (округлені до 2 знаків) + `timestamp = current_timestamp()`. `medal = NULL` — виступ без медалі, окрема група |
| 6.а | `foreach_batch_function`, «Етап 6.а» | `to_json(struct(*))` → топік `athlete_enriched_avg`, ключ — `sport\|medal\|sex\|country_noc` (для групи без медалі — `no_medal`). `ignoreNullFields=false`, щоб поле `medal: null` не зникало з JSON |
| 6.b | «Етап 6.b» | `write.format("jdbc").mode("append")` → таблиця `olympic_dataset.athlete_enriched_avg` |

**Як працює агрегація.** Це stateful streaming-агрегація з `outputMode("update")`: Spark тримає суми й кількості для кожної групи, а в кожен мікробатч (≤ 100 000 повідомлень, тобто 4 батчі на весь топік) потрапляють лише ті групи, середні яких змінились. Тому в таблиці MySQL одна група може мати кілька рядків: кожен з них — актуальне на момент `timestamp` середнє з урахуванням усіх оброблених на той момент результатів. Остаточне значення для групи — рядок з найбільшим `timestamp`.

### Запуск

Потрібні Docker, Python 3.10+ і Java 17+ (для PySpark 4 на хості).

```bash
cp .env.example .env            # задати свої паролі MySQL
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
set -a; source .env; set +a
cd part1_streaming
docker compose -p fp_kafka --env-file ../.env up -d --wait   # чекає, поки MySQL стане healthy; MySQL на :3307, Kafka на :9092
python load_mysql.py            # FTP csv -> MySQL olympic_dataset
python create_topics.py
python events_to_kafka.py
python streaming_pipeline.py --reset    # --reset: почати з початку топіку (видаляє checkpoint)
```

Після обробки всього топіку (у консолі перестають з'являтися нові батчі) — Ctrl+C, далі:

```bash
python output_consumer.py 20
python show_db_results.py
```

MySQL опубліковано на порту 3307 хоста, бо 3306 часто зайнятий локально встановленою MySQL (змінюється через `MYSQL_PORT` у `.env`).

## Частина 2. Batch Data Lake

```
FTP csv ─landing_to_bronze─> landing/*.csv, bronze/{table} (parquet)
        ─bronze_to_silver──> silver/{table}   (clean_text для текстових колонок + dropDuplicates)
        ─silver_to_gold────> gold/avg_stats   (join за athlete_id, avg weight/height за sport, medal, sex, country_noc + timestamp)
```

| Файл | Що робить |
|---|---|
| [landing_to_bronze.py](part2_batch/dags/polina_dyka_fp/landing_to_bronze.py) | `download_data()` із завдання завантажує `athlete_bio.csv` і `athlete_event_results.csv` у `landing/`; Spark читає csv (`multiLine`, бо в `description` є переноси рядків у лапках) і пише parquet у `bronze/{table}`. З назви першої колонки `athlete_event_results.csv` прибирається UTF-8 BOM |
| [bronze_to_silver.py](part2_batch/dags/polina_dyka_fp/bronze_to_silver.py) | `clean_text` як UDF для всіх колонок типу String, `dropDuplicates()`, запис у `silver/{table}` |
| [silver_to_gold.py](part2_batch/dags/polina_dyka_fp/silver_to_gold.py) | Join за `athlete_id`, `avg(weight)`, `avg(height)` для кожної комбінації `sport, medal, sex, country_noc`, колонка `timestamp`, запис у `gold/avg_stats` |
| [project_solution.py](part2_batch/dags/polina_dyka_fp/project_solution.py) | DAG `polina_dyka_fp_batch_datalake`: `landing_to_bronze >> bronze_to_silver >> silver_to_gold`, кожна job — `SparkSubmitOperator(conn_id="spark-default")` |

Кожна job завершується `df.show()` фінального датафрейму, тож результат видно в логах task-run.

Рішення щодо даних:

- **`height` / `weight` приводяться до DOUBLE ще в `bronze_to_silver`, до чистки тексту.** У csv близько 960 значень ваги — діапазони на кшталт `80-82`, через них Spark читає `weight` як рядок. `clean_text` прибирає дефіс, і `80-82` перетворився б на число `8082`: середня вага в деяких групах виходила понад 9 000 кг. Після `try_cast` діапазони стають NULL. Інші текстові колонки чистяться, як вимагає завдання.
- `clean_text` повертає NULL для NULL: без цього `str(None)` дав би рядок `'None'`.
- `medal = NULL` — виступ без медалі, окрема група.
- `country_noc` береться з `athlete_bio`, як і в Частині 1.
- Шлях до data lake задає `DATA_LAKE_ROOT` (у docker-compose — `/opt/airflow/data`, змонтовано в `part2_batch/data`). Без змінної jobs пишуть відносно поточної теки, тобто у `bronze/{table}` тощо, як у завданні.

### Запуск

```bash
cd part2_batch
printf 'AIRFLOW_UID=%s\n' "$(id -u)" > .env
docker compose -p fp_airflow build
docker compose -p fp_airflow up airflow-init      # також створює підключення spark-default (local[*])
docker compose -p fp_airflow up -d
```

UI: http://localhost:8081 (логін і пароль `airflow`) → DAG `polina_dyka_fp_batch_datalake` → Trigger.

Образ `apache/airflow:2.5.0` побудований на Debian bullseye, apt-пакети якого вже недоступні, тому Java 17 копіюється в [Dockerfile](part2_batch/Dockerfile) з офіційного образу `eclipse-temurin:17-jre`.

## Результати перевірочного запуску

**Частина 1.** 316 834 повідомлення оброблено за 4 мікробатчі. У таблиці `athlete_enriched_avg` і у вихідному топіку однаково по 13 717 записів: 10 905 груп з оновленнями по батчах (8 555 повідомлень — групи без медалі, з `medal: null`). Кількість груп збігається з прямим `GROUP BY` у MySQL. Звірка середніх з SQL-запитом: Athletics / Gold / Male / USA — 182.54 / 77.37, Handball / без медалі / Female / ANG — 174.36 / 72.61, і в стрімі, і в SQL.

**Частина 1 проти Частини 2.** Остаточні середні Частини 1 (рядок з найпізнішим `timestamp` для кожної групи) порівняно з `gold/avg_stats` після тієї самої чистки назв: набір груп однаковий (10 905), середні збігаються в 10 902 групах. Решта 3 відрізняються, бо Частина 2 за умовою прибирає дублікати рядків (`dropDuplicates` у `bronze_to_silver`), а Частина 1 рахує всі виступи. Максимальні остаточні середні в обох частинах — 150 кг і 208 см. (У таблиці MySQL трапляються й більші значення, до 160 кг, але це проміжні середні з перших батчів.)

`timestamp` у Kafka серіалізується в UTC (`...Z`), а MySQL JDBC записує його в часовому поясі JVM (Київ), тому в таблиці той самий момент показано на 2 години пізніше.

**Частина 2.** DAG відпрацював успішно (усі три task — success). `athlete_event_results`: 316 834 → 315 626 рядків після дедублікації. `gold/avg_stats`: 10 905 рядків; максимальні середні — 150 кг і 208 см (до виправлення з діапазонами ваги було понад 9 000 кг). Фільтр зросту й ваги, округлення до 2 знаків і порядок колонок — ті самі, що в Частині 1.

## Скриншоти

### Частина 1

Вихідний Kafka-топік (`python output_consumer.py 15`): перші повідомлення, підсумок по топіку й приклади груп без медалі (`medal: null`, ключ `...|no_medal|...`):

![Kafka output](screenshots/p1_kafka_output.png)

Вихідна таблиця в MySQL (`python show_db_results.py`): загальна статистика, останні записи й історія однієї групи по мікробатчах:

![Database](screenshots/p1_database.png)

### Частина 2

Граф відпрацьованого DAG:

![DAG graph](screenshots/p2_dag_graph.png)

`landing_to_bronze` — `df.show()` таблиць `bronze/athlete_bio` і `bronze/athlete_event_results`:

![landing_to_bronze](screenshots/p2_landing_to_bronze.png)

`bronze_to_silver` — очищені таблиці (без пробілів і спецсимволів), кількість рядків до й після дедублікації:

![bronze_to_silver](screenshots/p2_bronze_to_silver.png)

`silver_to_gold` — `gold/avg_stats` з повним `timestamp` виконання:

![silver_to_gold](screenshots/p2_silver_to_gold.png)
