"""Airflow DAG that runs Silver, Gold, and Gold metric checks sequentially."""

# ---------------------------------------------------------
# Imports
# ---------------------------------------------------------

import os
from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


# ---------------------------------------------------------
# Spark image and host project configuration
# ---------------------------------------------------------

SPARK_IMAGE = "ecommerce-spark:latest"
SPARK_PROJECT_PATH = os.environ.get("SPARK_PROJECT_PATH")

if not SPARK_PROJECT_PATH:
    raise ValueError(
        "SPARK_PROJECT_PATH must point to the host's ecommerce-data-platform/spark directory."
    )


# ---------------------------------------------------------
# Shared Spark data and output mounts
# ---------------------------------------------------------

spark_data_mounts = [
    Mount(
        source=f"{SPARK_PROJECT_PATH}/app/data",
        target="/opt/spark-app/app/data",
        type="bind",
    ),
    Mount(
        source=f"{SPARK_PROJECT_PATH}/gold",
        target="/opt/spark-app/gold",
        type="bind",
    ),
    Mount(
        source=f"{SPARK_PROJECT_PATH}/bi_export",
        target="/opt/spark-app/bi_export",
        type="bind",
    ),
]


# ---------------------------------------------------------
# DAG definition and batch task orchestration
# ---------------------------------------------------------

with DAG(
    dag_id="ecommerce_data_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["ecommerce", "data-engineering", "spark", "docker"],
) as dag:

    # ---------------------------------------------------------
    # Silver batch processing
    # ---------------------------------------------------------

    silver_processing = DockerOperator(
        task_id="silver_processing",
        image=SPARK_IMAGE,
        command=["python3", "run_silver_batch.py"],
        working_dir="/opt/spark-app",
        docker_url="unix:///var/run/docker.sock",
        mounts=spark_data_mounts,
        auto_remove="success",
        mount_tmp_dir=False,
    )

    # ---------------------------------------------------------
    # Gold batch processing
    # ---------------------------------------------------------

    gold_processing = DockerOperator(
        task_id="gold_processing",
        image=SPARK_IMAGE,
        command=["python3", "run_gold.py"],
        working_dir="/opt/spark-app",
        docker_url="unix:///var/run/docker.sock",
        mounts=spark_data_mounts,
        auto_remove="success",
        mount_tmp_dir=False,
    )

    # ---------------------------------------------------------
    # Gold metrics validation
    # ---------------------------------------------------------

    gold_validation = DockerOperator(
        task_id="gold_validation",
        image=SPARK_IMAGE,
        command=["python3", "tests/validate_gold_metrics.py"],
        working_dir="/opt/spark-app",
        docker_url="unix:///var/run/docker.sock",
        mounts=spark_data_mounts,
        auto_remove="success",
        mount_tmp_dir=False,
    )

    # Keep the batch dependencies explicit: Silver -> Gold -> validation.
    silver_processing >> gold_processing >> gold_validation
