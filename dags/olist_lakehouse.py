from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode, LoadMode

DBT_PROJECT_PATH = "/opt/airflow/dbt/olist"

with DAG(
    dag_id="olist_lakehouse",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["lakehouse", "olist", "iceberg"],
) as dag:
    land_olist = BashOperator(
        task_id="land_olist",
        bash_command="python /opt/airflow/jobs/land_olist.py",
    )

    load_bronze = BashOperator(
        task_id="load_bronze",
        bash_command="python /opt/airflow/jobs/load_bronze.py",
    )

    dbt_olist = DbtTaskGroup(
        group_id="dbt_olist",
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_PATH,
            install_dbt_deps=False,
        ),
        profile_config=ProfileConfig(
            profile_name="olist",
            target_name="dev",
            profiles_yml_filepath=f"{DBT_PROJECT_PATH}/profiles.yml",
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
        ),
    )

    validate_gold = BashOperator(
        task_id="validate_gold",
        bash_command="python /opt/airflow/jobs/validate_gold.py",
    )

    land_olist >> load_bronze >> dbt_olist >> validate_gold
