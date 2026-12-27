"""Use the real Airflow scheduler test harness with mocked AWS API responses."""
from hashlib import sha256
from io import BytesIO
from unittest import TestCase, main
from unittest.mock import Mock, patch

from airflow.exceptions import AirflowException
from airflow.models import DagBag
from lakehouse.dags import hs_claims as claims

BATCH = sha256(b"demo").hexdigest()


class Orchestration(TestCase):
    def test_import(self):
        bag = DagBag(dag_folder="lakehouse/dags", include_examples=False)
        self.assertFalse(bag.import_errors, bag.import_errors)
        self.assertEqual(len(bag.dags["healthsolver_claims"].tasks), 3)

    @patch.dict("os.environ", HS_JOB="test", HS_BUCKET="test")
    @patch("lakehouse.dags.hs_claims.client")
    def test_dag(self, factory):
        aws = factory.return_value
        aws.get_object.return_value = {"Body": BytesIO(b"demo")}
        aws.start_job_run.return_value = {"JobRunId": "jr_123"}
        aws.get_job_run.return_value = {"JobRun": {"JobRunState": "SUCCEEDED"}}
        result = claims.dag.test(run_conf={"batch": BATCH})
        self.assertEqual(result.state, "success")
        aws.start_job_run.assert_called_once_with(JobName="test", Arguments={"--batch": BATCH})
        aws.get_job_run.assert_called_once_with(JobName="test", RunId="jr_123")

    @patch.dict("os.environ", HS_JOB="test")
    @patch("lakehouse.dags.hs_claims.client")
    def test_sensor(self, factory):
        api = factory.return_value.get_job_run
        for state in ("FAILED", "STOPPED", "TIMEOUT", "ERROR", "EXPIRED", "UNKNOWN"):
            api.return_value = {"JobRun": {"JobRunState": state}}
            with self.assertRaises(AirflowException):
                claims.finished(Mock())
        api.return_value = {"JobRun": {"JobRunState": "RUNNING"}}
        self.assertFalse(claims.finished(Mock()))

    @patch.dict("os.environ", HS_BUCKET="test")
    @patch("lakehouse.dags.hs_claims.client")
    def test_bad_manifest(self, factory):
        factory.return_value.get_object.return_value = {"Body": BytesIO(b"bad")}
        for batch in (BATCH, "../escape"):
            with self.assertRaises(AirflowException):
                claims.preflight({"batch": batch})
        factory.return_value.start_job_run.assert_not_called()


if __name__ == "__main__":
    main()
