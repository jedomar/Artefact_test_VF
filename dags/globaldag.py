from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

JOBS = "/opt/airflow/jobs"
LANDING = "/opt/airflow/data/landing"
ARCHIVE = "/opt/airflow/data/archive"

with DAG(
    dag_id="GLOBAL_DAG",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"start": "2023-01-01", "end": "2023-01-08", "max_rows": 200000},
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
) as dag:

    download_data = BashOperator(
        task_id="download_data",
        bash_command=(
            f"rm -f {LANDING}/*.csv && "
            f"python {JOBS}/download_data.py "
            "--start {{ params.start }} --end {{ params.end }} "
            f"--max-rows {{{{ params.max_rows }}}} --out {LANDING}/taxi_trips.csv"
        ),
    )

    bronze = BashOperator(task_id="bronze", bash_command=f"cd {JOBS} && python bronze.py")
    silver = BashOperator(task_id="silver", bash_command=f"cd {JOBS} && python silver.py")
    gold = BashOperator(task_id="gold", bash_command=f"cd {JOBS} && python gold.py")

    archive_file = BashOperator(
        task_id="archive_file",
        bash_command=(
            f"mkdir -p {ARCHIVE} && "
            f"for f in {LANDING}/*.csv; do "
            f"mv \"$f\" {ARCHIVE}/$(date +%Y%m%d_%H%M%S)_$(basename \"$f\"); done"
        ),
    )

    download_data >> bronze >> silver >> gold >> archive_file
