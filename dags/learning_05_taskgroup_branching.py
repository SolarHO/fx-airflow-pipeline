
import logging

import pendulum

from airflow.sdk import (
    dag,
    task,
    task_group,
    Param,
    get_current_context,
)
from airflow.providers.standard.operators.empty import EmptyOperator

logger = logging.getLogger(__name__)


@dag(
    dag_id="learning_05_taskgroup_branching",
    description="Learning TaskGroup, Branching and Trigger Rules",
    start_date=pendulum.datetime(
        2026, 12, 7, tz="Asia/Seoul"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "has_data": Param(True, type="boolean"),
    },
    tags=["learning", "taskgroup", "branching"],
)
def taskgroup_branching():

    start = EmptyOperator(task_id="start")

    @task_group(group_id="ingestion")
    def ingestion_group():

        @task
        def extract():

            context = get_current_context()
            has_data = context["params"]["has_data"]

            if not has_data:
                logger.info("No exchange rate data found")
                return []

            records = [
                {"symbol": "USDKRW", "close": 1400.1},
                {"symbol": "USDKRW", "close": 1402.3},
                {"symbol": "USDKRW", "close": 1398.5},
            ]

            logger.info(
                "Extracted %s records", len(records)
            )

            return records

        @task
        def validate(records):

            for record in records:
                if record["close"] <= 0:
                    raise ValueError(
                        f"Invalid record: {record}"
                    )

            logger.info(
                "Validated %s records", len(records)
            )

            return records

        return validate(extract())

    @task.branch
    def choose_path(records):

        if records:
            logger.info("Data exists: processing selected")
            return "processing.transform"

        logger.info("No data: skip processing selected")
        return "skip_processing"

    @task_group(group_id="processing")
    def processing_group(records):

        @task
        def transform(records):

            prices = [
                record["close"] for record in records
            ]

            result = {
                "symbol": "USDKRW",
                "open": prices[0],
                "high": max(prices),
                "low": min(prices),
                "close": prices[-1],
                "count": len(prices),
            }

            logger.info("Transformed data: %s", result)

            return result

        @task
        def load(record):

            logger.info("Loaded data: %s", record)

        load(transform(records))

    @task
    def skip_processing():

        logger.info(
            "Processing skipped because no data exists"
        )

    end = EmptyOperator(
        task_id="end",
        trigger_rule="none_failed_min_one_success",
    )

    validated_data = ingestion_group()

    branch = choose_path(validated_data)

    processing = processing_group(validated_data)

    skipped = skip_processing()

    start >> validated_data.operator.task_group

    branch >> [processing, skipped]

    [processing, skipped] >> end


taskgroup_branching()
