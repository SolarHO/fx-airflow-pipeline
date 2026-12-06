
import logging

import pendulum

from airflow.sdk import dag, task
from airflow.providers.standard.operators.empty import EmptyOperator


logger = logging.getLogger(__name__)


@dag(
    dag_id="learning_01_basic_etl",
    description="Basic ETL pipeline for Airflow learning",
    start_date=pendulum.datetime(
        2026, 12, 1, tz="Asia/Seoul"
    ),
    schedule=None,
    catchup=False,
    tags=["learning", "etl", "forex"],
)
def basic_etl():

    start = EmptyOperator(task_id="start")

    @task
    def extract():
        records = [
            {
                "ts": "2026-12-01T09:00:00+09:00",
                "symbol": "USDKRW",
                "close": 1400.10,
            },
            {
                "ts": "2026-12-01T10:00:00+09:00",
                "symbol": "USDKRW",
                "close": 1402.30,
            },
            {
                "ts": "2026-12-01T11:00:00+09:00",
                "symbol": "USDKRW",
                "close": 1398.50,
            },
            {
                "ts": "2026-12-01T12:00:00+09:00",
                "symbol": "USDKRW",
                "close": 1401.20,
            },
            {
                "ts": "2026-12-01T13:00:00+09:00",
                "symbol": "USDKRW",
                "close": 1403.70,
            },
        ]

        logger.info("Extracted %s records", len(records))

        return records

    @task
    def transform(records):
        records = sorted(
            records,
            key=lambda row: row["ts"]
        )

        prices = [row["close"] for row in records]

        result = {
            "date": records[0]["ts"][:10],
            "symbol": records[0]["symbol"],
            "open": prices[0],
            "high": max(prices),
            "low": min(prices),
            "close": prices[-1],
            "record_count": len(records),
        }

        logger.info("Transformed data: %s", result)

        return result

    @task
    def load(result):
        logger.info("Loading daily OHLC data")

        for key, value in result.items():
            logger.info("%s: %s", key, value)

        logger.info("Simulated load completed")

    end = EmptyOperator(task_id="end")

    raw_data = extract()
    daily_data = transform(raw_data)
    load_task = load(daily_data)

    start >> raw_data
    load_task >> end


basic_etl()