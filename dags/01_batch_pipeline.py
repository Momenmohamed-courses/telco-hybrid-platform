"""Daily batch pipeline: validate the source files, copy to Bronze, build Silver, load PostgreSQL."""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="01_batch_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 11, 9),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["telco", "batch"],
) as dag:
    validate_source = BashOperator(
        task_id="validate_source",
        bash_command="cd /opt/project && python -m scripts.validate_dataset",
    )
    copy_to_bronze = BashOperator(
        task_id="copy_to_bronze",
        bash_command="cd /opt/project && python -m pipeline.bronze {{ ds }}",
    )
    batch_etl = BashOperator(
        task_id="batch_etl",
        bash_command="cd /opt/project && python -m spark.batch_etl {{ ds }}",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "cd /opt/project && /opt/airflow/dbt-venv/bin/dbt build "
            "--project-dir dbt/telco --profiles-dir dbt/telco"
        ),
    )

    score_customers = BashOperator(
        task_id="score_customers",
        bash_command="cd /opt/project && python -m workers.scoring_worker --all",
    )

    validate_source >> copy_to_bronze >> batch_etl >> dbt_build >> score_customers
