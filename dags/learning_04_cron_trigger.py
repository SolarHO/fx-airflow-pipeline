
import logging

import pendulum

from airflow.sdk import dag, task, get_current_context

logger = logging.getLogger(__name__)


@dag(
    dag_id="learning_04_cron_trigger",
    description="Learning cron trigger scheduling",
    start_date=pendulum.datetime(
        2026, 12, 7, tz="Asia/Seoul"
    ),
    schedule="*/1 * * * *",
    catchup=False,
    max_active_runs=1, #해당 DAG에서 동시 활성 상태로 실행 가능한 DAG RUN 수 제한
    is_paused_upon_creation=True, #DAG 최초 등록 시 일시정지 상태로 생성
    tags=["learning", "schedule", "cron"],
)
def cron_trigger():

    @task
    def inspect_schedule():

        context = get_current_context()

        logical_date = context["logical_date"]
        interval_start = context["data_interval_start"]
        interval_end = context["data_interval_end"]

        #DAG Interval 길이 계산(검증 지표)
        interval_seconds = (
            interval_end - interval_start
        ).total_seconds()

        result = {
            "run_id": context["run_id"],
            "logical_date": logical_date.isoformat(),
            "data_interval_start": interval_start.isoformat(),
            "data_interval_end": interval_end.isoformat(),
            "interval_seconds": interval_seconds,
            "executed_at_kst": pendulum.now(
                "Asia/Seoul"
            ).isoformat(),
        }

        for key, value in result.items():
            logger.info("%s: %s", key, value)

        return result

    inspect_schedule()


cron_trigger()
