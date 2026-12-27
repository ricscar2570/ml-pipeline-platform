mock_provider "aws" {}
run "protected_batch" {
  command = plan
  assert {
    condition     = aws_glue_job.claims.number_of_workers == 2 && aws_glue_job.claims.timeout == 30 && aws_glue_job.claims.execution_property[0].max_concurrent_runs == 1
    error_message = "Single writer and runtime limits must hold."
  }
  assert {
    condition     = !aws_s3_bucket.data.force_destroy && aws_s3_bucket_public_access_block.private.block_public_policy && aws_s3_bucket_public_access_block.private.restrict_public_buckets && aws_s3_bucket_public_access_block.private.block_public_acls && aws_s3_bucket_public_access_block.private.ignore_public_acls
    error_message = "Storage protection changed."
  }
  assert {
    condition     = aws_glue_job.claims.glue_version == "5.0" && aws_glue_job.claims.max_retries == 0
    error_message = "Review runtime compatibility and retries."
  }
}
run "reject_worker_spike" {
  command = plan
  variables { workers = 50 }
  expect_failures = [var.workers]
}
run "reject_database_injection" {
  command = plan
  variables { name = "bad.identifier" }
  expect_failures = [var.name]
}
