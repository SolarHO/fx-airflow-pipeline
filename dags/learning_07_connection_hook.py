
import logging
from decimal import Decimal

import pendulum

from airflow.sdk import dag, task, Param, get_current_context
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


logger = logging.getLogger(__name__)

CONN_ID = "fx_postgres"

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS public.exchange_rates (
    symbol VARCHAR(10) NOT NULL,
    rate_date DATE NOT NULL,
    open NUMERIC(12, 4) NOT NULL,
    high NUMERIC(12, 4) NOT NULL,
    low NUMERIC(12, 4) NOT NULL,
    close NUMERIC(12, 4) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (symbol, rate_date),

    CHECK (
        open > 0
        AND high > 0
        AND low > 0
        AND close > 0
    ),

    CHECK (
        high >= GREATEST(open, low, close)
        AND low <= LEAST(open, high, close)
    )
);
"""

UPSERT_SQL = """
INSERT INTO public.exchange_rates AS target (
    symbol,
    rate_date,
    open,
    high,
    low,
    close
)
VALUES (%s, %s, %s, %s, %s, %s)

ON CONFLICT (symbol, rate_date)
DO UPDATE SET
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    updated_at = NOW()

WHERE
    (
        target.open,
        target.high,
        target.low,
        target.close
    )
    IS DISTINCT FROM
    (
        EXCLUDED.open,
        EXCLUDED.high,
        EXCLUDED.low,
        EXCLUDED.close
    );
"""


@dag(
    dag_id="learning_07_connection_hook",
    description="Learning PostgreSQL Connection, Hook and UPSERT",
    start_date=pendulum.datetime(
        2026, 12, 11, tz="Asia/Seoul"
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    params={
        "update_data": Param(False, type="boolean"),
        "invalid_data": Param(False, type="boolean"),
    },
    tags=["learning", "connection", "hook", "postgres"],
)
def connection_hook():

    start = EmptyOperator(task_id="start")

    @task
    def check_connection():

        hook = PostgresHook(
            postgres_conn_id=CONN_ID
        )

        result = hook.get_first("""
            SELECT
                current_database(),
                current_user,
                session_user;
        """)

        if result is None:
            raise RuntimeError(
                "Connection check returned no result"
            )

        database_name, current_user, session_user = result

        if (
            database_name != "fx_warehouse"
            or current_user != "fx_writer"
            or session_user != "fx_writer"
        ):
            raise ValueError(
                f"Unexpected connection: {result}"
            )

        connection_info = {
            "database": database_name,
            "current_user": current_user,
            "session_user": session_user,
        }

        logger.info(
            "Connection validated: %s",
            connection_info,
        )

        return connection_info

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=CONN_ID,
        sql=CREATE_TABLE_SQL,
        autocommit=False,
        do_xcom_push=False,
    )

    @task
    def extract():

        context = get_current_context()

        update_data = context["params"]["update_data"]
        invalid_data = context["params"]["invalid_data"]

        records = [
            {
                "symbol": "USDKRW",
                "rate_date": "2026-12-01",
                "open": "1400.1000",
                "high": "1406.0000",
                "low": "1398.5000",
                "close": (
                    "1405.5000"
                    if update_data
                    else "1400.1000"
                ),
            },
            {
                "symbol": "USDKRW",
                "rate_date": "2026-12-02",
                "open": "1400.1000",
                "high": "1404.5000",
                "low": "1399.2000",
                "close": "1402.3000",
            },
            {
                "symbol": "USDKRW",
                "rate_date": "2026-12-03",
                "open": "1402.3000",
                "high": "1403.7000",
                "low": "1397.5000",
                "close": (
                    "-1398.5000"
                    if invalid_data
                    else "1398.5000"
                ),
            },
        ]

        logger.info(
            "Extracted %s records",
            len(records),
        )

        return records

    @task
    def load(records):

        hook = PostgresHook(
            postgres_conn_id=CONN_ID
        )

        statements = []
        parameters = []

        for record in records:

            statements.append(UPSERT_SQL)

            parameters.append((
                record["symbol"],
                record["rate_date"],
                Decimal(record["open"]),
                Decimal(record["high"]),
                Decimal(record["low"]),
                Decimal(record["close"]),
            ))

        conn = hook.get_conn()

        try:
            conn.autocommit = False

            affected_rows = 0

            with conn.cursor() as cursor:

                for statement, params in zip(
                    statements,
                    parameters,
                ):
                    logger.info(
                        "Executing UPSERT: symbol=%s, rate_date=%s, close=%s",
                        params[0],
                        params[1],
                        params[5],
                    )

                    cursor.execute(statement, params)

                    affected_rows += cursor.rowcount

                    logger.info(
                        "UPSERT executed: affected_rows=%s, committed=False",
                        cursor.rowcount,
                    )

            conn.commit()

            logger.info(
                "Transaction committed successfully"
            )

        except Exception:
            conn.rollback()

            logger.exception(
                "Transaction rolled back"
            )

            raise

        finally:
            conn.close()

        result = {
            "input_records": len(records),
            "affected_rows": affected_rows,
            "unchanged_records": (
                len(records) - affected_rows
            ),
        }

        logger.info("Load result: %s", result)

        return result

    @task
    def verify(records, load_result):

        hook = PostgresHook(
            postgres_conn_id=CONN_ID
        )

        verified_records = 0

        for record in records:

            result = hook.get_first(
                """
                SELECT
                    open,
                    high,
                    low,
                    close
                FROM public.exchange_rates
                WHERE symbol = %s
                    AND rate_date = %s;
                """,
                parameters=(
                    record["symbol"],
                    record["rate_date"],
                ),
            )

            expected = tuple(
                Decimal(record[column])
                for column in (
                    "open",
                    "high",
                    "low",
                    "close",
                )
            )

            if result is None or tuple(result) != expected:
                raise ValueError(
                    f"Data verification failed: {record}"
                )

            verified_records += 1

        result = {
            "verified_records": verified_records,
            "affected_rows": load_result["affected_rows"],
            "status": "success",
        }

        logger.info(
            "Verification result: %s",
            result,
        )

        return result

    end = EmptyOperator(task_id="end")

    connection_check = check_connection()
    records = extract()
    load_result = load(records)
    verification = verify(records, load_result)

    start >> connection_check >> create_table >> records

    verification >> end


connection_hook()
