from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "amlan",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

DBT_CMD_PREFIX = 'export PATH="$HOME/.local/bin:$PATH" && cd /opt/airflow/dbt_project'

with DAG(
    dag_id="ride_sharing_dbt_transformation",
    default_args=default_args,
    description="Automated Silver -> Snapshot -> Gold -> Data Quality Tests pipeline using dbt-oss",
    schedule_interval="0 */6 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["dbt", "silver", "gold", "scd2", "reconciliation"],
) as dag:

    run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=f"{DBT_CMD_PREFIX} && dbt run --select staging",
    )

    run_snapshots = BashOperator(
        task_id="dbt_snapshot_scd2",
        bash_command=f"{DBT_CMD_PREFIX} && dbt snapshot",
    )

    run_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=f"{DBT_CMD_PREFIX} && dbt run --select marts",
    )

    run_tests = BashOperator(
        task_id="dbt_test_quality_gate",
        bash_command=f"{DBT_CMD_PREFIX} && dbt test",
    )

    # End-to-End Task Dependency Chain
    run_silver >> run_snapshots >> run_gold >> run_tests