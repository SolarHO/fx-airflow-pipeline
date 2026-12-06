
import logging
from datetime import timedelta

import pendulum

from airflow.sdk import dag, task, get_current_context
from airflow.providers.standard.operators.empty import EmptyOperator


logger = logging.getLogger(__name__)


@dag(
    dag_id="learning_02_retry",
    description="Learning task retry and failure recovery",
    start_date=pendulum.datetime(
        2026, 12, 1, tz="Asia/Seoul"
    ),
    schedule=None,
    catchup=False,
    tags=["learning", "retry", "failure"],
)
def retry_example():

    start = EmptyOperator(task_id="start")

    @task(
        retries=2, #최초 실행 실패 후 최대 두 번 더 실행
        retry_delay=timedelta(seconds=30), #실패한 task 재시도 전 30초 대기
    )
    def extract():

        context = get_current_context() #현재 실행중인 task의 context 정보
        try_number = context["ti"].try_number

        logger.info("Current attempt: %s", try_number)

        if try_number == 1:
            logger.warning("Simulating temporary API failure")

            raise RuntimeError(
                "Temporary exchange rate API failure"
            )

        logger.info("API connection successful")

        return {
            "symbol": "USDKRW",
            "close": 1400.1,
        }

    @task
    def transform(record):

        logger.info("Received data: %s", record)

        return record

    end = EmptyOperator(task_id="end")

    raw_data = extract()
    result = transform(raw_data)

    start >> raw_data
    result >> end


retry_example()
