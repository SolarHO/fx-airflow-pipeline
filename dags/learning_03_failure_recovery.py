
import logging
from datetime import timedelta

import pendulum

from airflow.sdk import dag, task
from airflow.providers.standard.operators.empty import EmptyOperator


logger = logging.getLogger(__name__)


@dag(
    dag_id="learning_03_failure_recovery",
    description="Learning permanent failure and manual recovery",
    start_date=pendulum.datetime(
        2026, 12, 1, tz="Asia/Seoul"
    ),
    schedule=None,
    catchup=False,
    tags=["learning", "failure", "recovery"],
)
def failure_recovery():

    start = EmptyOperator(task_id="start")

    @task
    def extract():
        return {
            "symbol": "USDKRW",
            # "close": -1400.1,
            "close": 1400.1,
        }

    @task(
        retries=2,
        retry_delay=timedelta(seconds=15),
    )
    def validate(record):

        price = record["close"]

        if price <= 0:
            raise ValueError(
                f"Invalid exchange rate: {price}"
            )

        logger.info("Validation successful")

        return record

    @task
    def transform(record):

        result = {
            "symbol": record["symbol"],
            "close": round(record["close"], 2),
        }

        return result

    @task
    def load(record):
        logger.info("Loaded record: %s", record)

    end = EmptyOperator(task_id="end")

    raw_data = extract()
    validated_data = validate(raw_data)
    transformed_data = transform(validated_data)
    load_task = load(transformed_data)

    start >> raw_data
    load_task >> end


failure_recovery()
