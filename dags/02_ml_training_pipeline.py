"""Manual ML pipeline: check Gold, compare feature selection methods, train and save the model."""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="02_ml_training_pipeline",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["telco", "ml"],
) as dag:
    check_gold = BashOperator(
        task_id="check_gold",
        bash_command="cd /opt/project && python -m ml.check_gold",
    )
    select_features = BashOperator(
        task_id="select_features",
        bash_command="cd /opt/project && python -m ml.feature_selection",
    )
    train_model = BashOperator(
        task_id="train_model",
        bash_command="cd /opt/project && python -m ml.train",
    )

    check_gold >> select_features >> train_model
