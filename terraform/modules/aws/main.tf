locals {
  prefix = "${var.project_name}-${var.environment}"
}

# ──────────────────────────────────────────────
# VPC for EKS + Glue
# ──────────────────────────────────────────────
module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.0"

  name = "${local.prefix}-vpc"
  cidr = "10.0.0.0/16"

  azs             = ["${var.aws_region}a", "${var.aws_region}b"]
  private_subnets = ["10.0.1.0/24", "10.0.2.0/24"]
  public_subnets  = ["10.0.101.0/24", "10.0.102.0/24"]

  enable_nat_gateway   = true
  single_nat_gateway   = true  # Cost saving for POC
  enable_dns_hostnames = true
  enable_dns_support   = true

  public_subnet_tags = {
    "kubernetes.io/role/elb" = 1
  }

  private_subnet_tags = {
    "kubernetes.io/role/internal-elb" = 1
  }

  tags = {
    Project     = var.project_name
    Environment = var.environment
  }
}

# ──────────────────────────────────────────────
# S3 Buckets — Raw / Stage / Analytics
# ──────────────────────────────────────────────
resource "aws_s3_bucket" "raw" {
  bucket        = "${local.prefix}-raw"
  force_destroy = true  # POC only — easy cleanup

  tags = {
    Layer = "raw"
  }
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket" "stage" {
  bucket        = "${local.prefix}-stage"
  force_destroy = true

  tags = {
    Layer = "stage"
  }
}

resource "aws_s3_bucket" "analytics" {
  bucket        = "${local.prefix}-analytics"
  force_destroy = true

  tags = {
    Layer = "analytics"
  }
}

# ──────────────────────────────────────────────
# S3 bucket notifications for Snowpipe
# ──────────────────────────────────────────────
resource "aws_s3_bucket_notification" "analytics_notification" {
  bucket = aws_s3_bucket.analytics.id

  queue {
    queue_arn     = aws_sqs_queue.snowpipe_notifications.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "service_orders/"
  }

  queue {
    queue_arn     = aws_sqs_queue.snowpipe_notifications.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "claims/"
  }
}

resource "aws_sqs_queue" "snowpipe_notifications" {
  name = "${local.prefix}-snowpipe-notifications"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { Service = "s3.amazonaws.com" }
        Action    = "SQS:SendMessage"
        Resource  = "arn:aws:sqs:${var.aws_region}:*:${local.prefix}-snowpipe-notifications"
        Condition = {
          ArnEquals = {
            "aws:SourceArn" = aws_s3_bucket.analytics.arn
          }
        }
      }
    ]
  })
}

# ──────────────────────────────────────────────
# IAM Role — Glue
# ──────────────────────────────────────────────
resource "aws_iam_role" "glue" {
  name = "${local.prefix}-glue-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Service = "glue.amazonaws.com"
        }
        Action = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "glue_s3" {
  name = "${local.prefix}-glue-s3-policy"
  role = aws_iam_role.glue.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.raw.arn,
          "${aws_s3_bucket.raw.arn}/*",
          aws_s3_bucket.stage.arn,
          "${aws_s3_bucket.stage.arn}/*",
          aws_s3_bucket.analytics.arn,
          "${aws_s3_bucket.analytics.arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "glue:*",
          "logs:*"
        ]
        Resource = "*"
      },
      {
        Effect = "Allow"
        Action = [
          "lakeformation:GetDataAccess"
        ]
        Resource = "*"
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# ──────────────────────────────────────────────
# IAM User — ADF (Azure Data Factory writes to S3)
# ──────────────────────────────────────────────
resource "aws_iam_user" "adf" {
  name = "${local.prefix}-adf-user"
}

resource "aws_iam_access_key" "adf" {
  user = aws_iam_user.adf.name
}

resource "aws_iam_user_policy" "adf_s3_write" {
  name = "${local.prefix}-adf-s3-write"
  user = aws_iam_user.adf.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:PutObject",
          "s3:GetObject",
          "s3:ListBucket",
          "s3:GetBucketLocation",
          "s3:DeleteObject"
        ]
        Resource = [
          aws_s3_bucket.raw.arn,
          "${aws_s3_bucket.raw.arn}/*"
        ]
      }
    ]
  })
}

# ──────────────────────────────────────────────
# IAM Role — Snowpipe
# ──────────────────────────────────────────────
resource "aws_iam_role" "snowpipe" {
  name = "${local.prefix}-snowpipe-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          AWS = var.snowflake_storage_aws_iam_user_arn
        }
        Action = "sts:AssumeRole"
        Condition = {
          StringEquals = {
            "sts:ExternalId" = var.snowflake_storage_aws_external_id
          }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "snowpipe_s3" {
  name = "${local.prefix}-snowpipe-s3"
  role = aws_iam_role.snowpipe.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:GetObjectVersion",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.analytics.arn,
          "${aws_s3_bucket.analytics.arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:GetQueueAttributes"
        ]
        Resource = aws_sqs_queue.snowpipe_notifications.arn
      }
    ]
  })
}

# ──────────────────────────────────────────────
# Glue Catalog Database
# ──────────────────────────────────────────────
resource "aws_glue_catalog_database" "vitrex" {
  name = replace(local.prefix, "-", "_")
}

# ──────────────────────────────────────────────
# Glue Job #1 — Raw → Stage (Iceberg MERGE + PII masking)
# ──────────────────────────────────────────────
resource "aws_s3_object" "glue_script_raw_to_stage" {
  bucket = aws_s3_bucket.raw.id
  key    = "scripts/raw_to_stage.py"
  source = "${path.module}/../../../glue/raw_to_stage/raw_to_stage.py"
  etag   = filemd5("${path.module}/../../../glue/raw_to_stage/raw_to_stage.py")
}

resource "aws_glue_job" "raw_to_stage" {
  name     = "${local.prefix}-raw-to-stage"
  role_arn = aws_iam_role.glue.arn

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.raw.id}/scripts/raw_to_stage.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--datalake-formats"                 = "iceberg"
    "--conf"                             = "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://${aws_s3_bucket.stage.id}/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO"
    "--S3_BUCKET_RAW"                    = aws_s3_bucket.raw.id
    "--S3_BUCKET_STAGE"                  = aws_s3_bucket.stage.id
    "--GLUE_DATABASE"                    = aws_glue_catalog_database.vitrex.name
    "--TempDir"                          = "s3://${aws_s3_bucket.raw.id}/tmp/"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log"  = "true"
  }

  glue_version      = "4.0"
  number_of_workers = 2
  worker_type       = "G.1X"
  timeout           = 30

  tags = {
    Layer = "raw-to-stage"
  }
}

# ──────────────────────────────────────────────
# Glue Job #2 — Stage → Analytics (star schema)
# ──────────────────────────────────────────────
resource "aws_s3_object" "glue_script_stage_to_analytics" {
  bucket = aws_s3_bucket.raw.id
  key    = "scripts/stage_to_analytics.py"
  source = "${path.module}/../../../glue/stage_to_analytics/stage_to_analytics.py"
  etag   = filemd5("${path.module}/../../../glue/stage_to_analytics/stage_to_analytics.py")
}

resource "aws_glue_job" "stage_to_analytics" {
  name     = "${local.prefix}-stage-to-analytics"
  role_arn = aws_iam_role.glue.arn

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.raw.id}/scripts/stage_to_analytics.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--datalake-formats"                 = "iceberg"
    "--conf"                             = "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://${aws_s3_bucket.analytics.id}/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO"
    "--S3_BUCKET_STAGE"                  = aws_s3_bucket.stage.id
    "--S3_BUCKET_ANALYTICS"              = aws_s3_bucket.analytics.id
    "--GLUE_DATABASE"                    = aws_glue_catalog_database.vitrex.name
    "--TempDir"                          = "s3://${aws_s3_bucket.raw.id}/tmp/"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log"  = "true"
  }

  glue_version      = "4.0"
  number_of_workers = 2
  worker_type       = "G.1X"
  timeout           = 30

  tags = {
    Layer = "stage-to-analytics"
  }
}

# ──────────────────────────────────────────────
# Glue Triggers — Schedule
# ──────────────────────────────────────────────
resource "aws_glue_trigger" "raw_to_stage_trigger" {
  name     = "${local.prefix}-raw-to-stage-trigger"
  type     = "SCHEDULED"
  schedule = "cron(0/15 * * * ? *)"  # Every 15 minutes

  actions {
    job_name = aws_glue_job.raw_to_stage.name
  }

  tags = {
    Layer = "raw-to-stage"
  }
}

resource "aws_glue_trigger" "stage_to_analytics_trigger" {
  name = "${local.prefix}-stage-to-analytics-trigger"
  type = "CONDITIONAL"

  predicate {
    conditions {
      job_name = aws_glue_job.raw_to_stage.name
      state    = "SUCCEEDED"
    }
  }

  actions {
    job_name = aws_glue_job.stage_to_analytics.name
  }

  tags = {
    Layer = "stage-to-analytics"
  }
}

# ──────────────────────────────────────────────
# Athena Workgroup
# ──────────────────────────────────────────────
resource "aws_athena_workgroup" "vitrex" {
  name = "${local.prefix}-workgroup"

  configuration {
    result_configuration {
      output_location = "s3://${aws_s3_bucket.analytics.id}/athena-results/"
    }

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
  }
}
