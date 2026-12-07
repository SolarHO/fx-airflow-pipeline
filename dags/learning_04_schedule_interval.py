
import logging

import pendulum

from airflow.sdk import dag, task, get_current_context
from airflow.timetables.interval import CronDataIntervalTimetable

logger = logging.getLogger(__name__)


@dag(
    dag_id="learning_04_schedule_interval",
    description="Learning data interval scheduling",
    start_date=pendulum.datetime(
        2026, 12, 7, tz="Asia/Seoul"
    ),
    schedule=CronDataIntervalTimetable(
        "*/1 * * * *",
        timezone="Asia/Seoul",
    ),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["learning", "schedule", "data_interval"],
)
def schedule_interval():

    @task
    def inspect_schedule():

        context = get_current_context()

        logical_date = context["logical_date"]
        interval_start = context["data_interval_start"]
        interval_end = context["data_interval_end"]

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


schedule_interval()
