
import logging
import time

import pendulum

from airflow.sdk import dag, task
from airflow.providers.standard.operators.empty import EmptyOperator

logger = logging.getLogger(__name__)


@dag(
    dag_id="learning_06_pool_parallelism",
    description="Learning Pool and Parallel Task Execution",
    start_date=pendulum.datetime(
        2026, 12, 7, tz="Asia/Seoul"
    ),
    schedule=None,
    catchup=False,
    max_active_tasks=4,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["learning", "pool", "parallelism"],
)
def pool_parallelism():

    start = EmptyOperator(task_id="start")

    @task(
        pool="learning_model_pool",
        pool_slots=1,
    )
    def train_model(model_name: str):

        started_at = pendulum.now("Asia/Seoul")
        start_time = time.perf_counter()

        logger.info(
            "Model training started: %s",
            model_name,
        )

        # Simulate model training
        time.sleep(10)

        elapsed_seconds = (
            time.perf_counter() - start_time
        )

        finished_at = pendulum.now("Asia/Seoul")

        result = {
            "model": model_name,
            "started_at_kst": started_at.isoformat(),
            "finished_at_kst": finished_at.isoformat(),
            "elapsed_seconds": round(
                elapsed_seconds, 3
            ),
        }

        logger.info(
            "Model training completed: %s",
            result,
        )

        return result

    dlinear = train_model.override(
        task_id="train_dlinear"
    )(model_name="DLinear")

    lstm = train_model.override(
        task_id="train_lstm"
    )(model_name="LSTM")

    gru = train_model.override(
        task_id="train_gru"
    )(model_name="GRU")

    arima = train_model.override(
        task_id="train_arima"
    )(model_name="ARIMA")

    end = EmptyOperator(task_id="end")

    start >> [dlinear, lstm, gru, arima]

    [dlinear, lstm, gru, arima] >> end


pool_parallelism()
