variable "region" {
  type    = string
  default = "eu-west-1"
}
variable "name" {
  type    = string
  default = "hs_synthetic"
  validation {
    condition     = can(regex("^[a-z][a-z0-9_]{2,30}$", var.name))
    error_message = "Use 3 to 31 lowercase letters, digits or underscores starting with a letter."
  }
}
variable "workers" {
  type    = number
  default = 2
  validation {
    condition     = contains([2, 3, 4], var.workers)
    error_message = "Choose 2, 3 or 4 G.1X workers."
  }
}
data "aws_caller_identity" "current" {}
locals {
  db     = "arn:aws:glue:${var.region}:${data.aws_caller_identity.current.account_id}"
  bucket = aws_s3_bucket.data
  script = "${path.module}/../job.py"
}
resource "aws_s3_bucket" "data" {
  bucket_prefix = "${replace(var.name, "_", "-")}-"
  force_destroy = false
  tags          = { Dataset = "SyntheticOnly" }
}
resource "aws_s3_bucket_public_access_block" "private" {
  bucket                  = local.bucket.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_server_side_encryption_configuration" "encryption" {
  bucket = local.bucket.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}
resource "aws_s3_bucket_versioning" "recovery" {
  bucket = local.bucket.id
  versioning_configuration {
    status = "Enabled"
  }
}
resource "aws_s3_object" "script" {
  bucket      = local.bucket.id
  key         = "scripts/${filesha256(local.script)}.py"
  source      = local.script
  source_hash = filesha256(local.script)
  depends_on  = [aws_s3_bucket_versioning.recovery, aws_s3_bucket_public_access_block.private]
}
resource "aws_glue_catalog_database" "catalog" {
  name         = var.name
  location_uri = "s3://${local.bucket.id}/warehouse/"
}
resource "aws_iam_role" "job" {
  name_prefix = "${var.name}-"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "glue.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}
resource "aws_iam_role_policy" "access" {
  role = aws_iam_role.job.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"], Resource = local.bucket.arn },
      { Effect = "Allow", Action = ["s3:GetObject"], Resource = ["${local.bucket.arn}/landing/*", "${local.bucket.arn}/scripts/*"] },
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"], Resource = ["${local.bucket.arn}/warehouse/*", "${local.bucket.arn}/tmp/*"] },
      { Effect = "Allow", Action = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable", "glue:GetTableVersion", "glue:GetTableVersions"],
      Resource = ["${local.db}:catalog", "${local.db}:database/${var.name}", "${local.db}:table/${var.name}/*"] },
      { Effect = "Allow", Action = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      Resource = "arn:aws:logs:${var.region}:${data.aws_caller_identity.current.account_id}:log-group:/aws-glue/*" },
      { Effect = "Allow", Action = "cloudwatch:PutMetricData", Resource = "*", Condition = { StringEquals = { "cloudwatch:namespace" = "Glue" } } }
    ]
  })
}
resource "aws_glue_job" "claims" {
  name              = var.name
  role_arn          = aws_iam_role.job.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = var.workers
  timeout           = 30
  max_retries       = 0
  execution_property {
    max_concurrent_runs = 1
  }
  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${local.bucket.id}/${aws_s3_object.script.key}"
  }
  non_overridable_arguments = {
    "--bucket"           = local.bucket.id
    "--database"         = aws_glue_catalog_database.catalog.name
    "--datalake-formats" = "iceberg"
    "--enable-metrics"   = "true"
    "--TempDir"          = "s3://${local.bucket.id}/tmp/"
    "--conf" = join(" --conf ", [
      "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
      "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
      "spark.sql.catalog.glue_catalog.warehouse=s3://${local.bucket.id}/warehouse/",
      "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
      "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO"
    ])
  }
  depends_on = [aws_iam_role_policy.access, aws_s3_bucket_server_side_encryption_configuration.encryption]
}
output "bucket" { value = local.bucket.id }
output "job" { value = aws_glue_job.claims.name }
output "region" { value = var.region }
