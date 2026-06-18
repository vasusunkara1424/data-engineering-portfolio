################################################################################
# AWS Data Pipeline — Terraform Infrastructure
# Roles: AWS Data Engineer, Data Infrastructure Engineer
################################################################################

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# ── S3 DATA LAKE ──────────────────────────────────────────────────────────────
resource "aws_s3_bucket" "data_lake" {
  bucket        = "${var.project_name}-data-lake-${var.environment}"
  force_destroy = false

  tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "Terraform"
  }
}

resource "aws_s3_bucket_versioning" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_object" "raw_prefix" {
  bucket  = aws_s3_bucket.data_lake.id
  key     = "raw/"
  content = ""
}

resource "aws_s3_object" "processed_prefix" {
  bucket  = aws_s3_bucket.data_lake.id
  key     = "processed/"
  content = ""
}

# ── IAM ROLE FOR GLUE ────────────────────────────────────────────────────────
resource "aws_iam_role" "glue_role" {
  name = "${var.project_name}-glue-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3_access" {
  name = "glue-s3-access"
  role = aws_iam_role.glue_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
        Resource = [
          aws_s3_bucket.data_lake.arn,
          "${aws_s3_bucket.data_lake.arn}/*"
        ]
      }
    ]
  })
}

# ── AWS GLUE ETL JOB ─────────────────────────────────────────────────────────
resource "aws_glue_job" "sales_etl" {
  name         = "${var.project_name}-sales-etl"
  role_arn     = aws_iam_role.glue_role.arn
  glue_version = "4.0"
  worker_type  = "G.1X"
  number_of_workers = 2

  command {
    script_location = "s3://${aws_s3_bucket.data_lake.bucket}/scripts/glue_etl_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--SOURCE_S3_PATH"       = "s3://${aws_s3_bucket.data_lake.bucket}/raw/"
    "--TARGET_S3_PATH"       = "s3://${aws_s3_bucket.data_lake.bucket}/processed/"
    "--REDSHIFT_TABLE"       = "public.sales_fact"
    "--enable-metrics"       = "true"
    "--enable-spark-ui"      = "true"
    "--spark-event-logs-path" = "s3://${aws_s3_bucket.data_lake.bucket}/spark-logs/"
    "--TempDir"              = "s3://${aws_s3_bucket.data_lake.bucket}/tmp/"
    "--job-bookmark-option"  = "job-bookmark-enable"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  tags = {
    Project     = var.project_name
    Environment = var.environment
  }
}

# ── GLUE TRIGGER (Scheduled) ──────────────────────────────────────────────────
resource "aws_glue_trigger" "daily_etl" {
  name     = "${var.project_name}-daily-trigger"
  type     = "SCHEDULED"
  schedule = "cron(0 2 * * ? *)"  # 2 AM UTC daily

  actions {
    job_name = aws_glue_job.sales_etl.name
  }

  tags = {
    Project = var.project_name
  }
}

# ── OUTPUTS ───────────────────────────────────────────────────────────────────
output "s3_bucket_name" {
  value = aws_s3_bucket.data_lake.bucket
}

output "glue_job_name" {
  value = aws_glue_job.sales_etl.name
}
