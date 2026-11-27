"""Виводить вміст вихідної таблиці MySQL (для скриншоту бази даних).

Кожен мікробатч дописує оновлені середні з новим timestamp, тому показуємо
загальну статистику, останні записи й кілька груп з історією оновлень.
"""
import os

import mysql.connector

from configs import MYSQL_DB, MYSQL_HOST, MYSQL_PORT, OUTPUT_TABLE

conn = mysql.connector.connect(
    host=MYSQL_HOST, port=int(MYSQL_PORT), database=MYSQL_DB,
    user=os.getenv("MYSQL_USER"), password=os.getenv("MYSQL_PASSWORD"),
)
cur = conn.cursor()


def show(title, sql):
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    rows = [["NULL" if v is None else v for v in r] for r in cur.fetchall()]
    widths = [max(len(str(c)), *(len(str(r[i])) for r in rows)) if rows else len(c) for i, c in enumerate(cols)]
    line = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
    print(f"\n{title}\n{line}")
    print("| " + " | ".join(str(c).ljust(w) for c, w in zip(cols, widths)) + " |")
    print(line)
    for r in rows:
        print("| " + " | ".join(str(v).ljust(w) for v, w in zip(r, widths)) + " |")
    print(line)


show(f"SELECT COUNT(*) ... FROM {MYSQL_DB}.{OUTPUT_TABLE}",
     f"SELECT COUNT(*) AS `rows`, "
     f"COUNT(DISTINCT sport, IFNULL(medal, 'no_medal'), sex, country_noc) AS `groups`, "  # NULL-медаль теж група
     f"COUNT(DISTINCT timestamp) AS batches, MIN(timestamp) AS first_ts, MAX(timestamp) AS last_ts "
     f"FROM {OUTPUT_TABLE}")
show("Latest rows",
     f"SELECT * FROM {OUTPUT_TABLE} ORDER BY timestamp DESC, sport, medal, sex, country_noc LIMIT 15")
show("History of one group (running averages after each micro-batch)",
     f"SELECT * FROM {OUTPUT_TABLE} WHERE sport = 'Athletics' AND medal = 'Gold' "
     f"AND sex = 'Male' AND country_noc = 'USA' ORDER BY timestamp")
conn.close()
