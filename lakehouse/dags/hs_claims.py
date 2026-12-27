"""Airflow 2.11 DAG for immutable synthetic batches. Manual triggers only."""
from datetime import datetime, timedelta, timezone
import hashlib
import os
import re

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor


def client(service):
    import boto3
    return boto3.client(service, region_name=os.environ["AWS_REGION"])


def preflight(params, **_):
    batch = params["batch"]
    if not re.fullmatch("[a-f0-9]{64}", batch):
        raise AirflowException("Invalid batch")
    bucket = os.environ["HS_BUCKET"]
    key = f"landing/{batch}/manifest.json"
    with client("s3").get_object(Bucket=bucket, Key=key)["Body"] as body:
        if hashlib.sha256(body.read()).hexdigest() != batch:
            raise AirflowException("Manifest integrity failure")
    return batch


def submit(ti, **_):
    batch = ti.xcom_pull(task_ids="validate_manifest")
    return client("glue").start_job_run(
        JobName=os.environ["HS_JOB"], Arguments={"--batch": batch}
    )["JobRunId"]


def finished(ti, **_):
    run_id = ti.xcom_pull(task_ids="submit_glue")
    response = client("glue").get_job_run(JobName=os.environ["HS_JOB"], RunId=run_id)
    state = response["JobRun"]["JobRunState"]
    if state == "SUCCEEDED":
        return True
    if state in {"STARTING", "WAITING", "RUNNING", "STOPPING"}:
        return False
    raise AirflowException(f"Glue job {run_id} ended in {state}")


with DAG(
    "healthsolver_claims",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None, catchup=False, max_active_runs=1,
    params={"batch": Param(type="string", pattern="^[a-f0-9]{64}$")},
    dagrun_timeout=timedelta(minutes=45), tags=["synthetic", "iceberg"],
) as dag:
    validate = PythonOperator(task_id="validate_manifest", python_callable=preflight, retries=1)
    start = PythonOperator(task_id="submit_glue", python_callable=submit, retries=0)
    wait = PythonSensor(task_id="await_snapshot", python_callable=finished, mode="reschedule",
                        poke_interval=60, timeout=2400, retries=0)
    validate >> start >> wait
