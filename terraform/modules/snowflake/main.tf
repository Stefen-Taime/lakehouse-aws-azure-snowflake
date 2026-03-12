terraform {
  required_providers {
    snowflake = {
      source  = "Snowflake-Labs/snowflake"
      version = "~> 0.100"
    }
  }
}

locals {
  db_name = upper(replace("${var.project_name}_${var.environment}", "-", "_"))
}

# ──────────────────────────────────────────────
# Database
# ──────────────────────────────────────────────
resource "snowflake_database" "main" {
  name    = local.db_name
  comment = "Vitrex Canada POC Data Lake - ${var.environment}"
}

# ──────────────────────────────────────────────
# Schemas
# ──────────────────────────────────────────────
resource "snowflake_schema" "raw" {
  database = snowflake_database.main.name
  name     = "RAW"
  comment  = "Raw data ingested from S3 via Snowpipe"
}

resource "snowflake_schema" "staging" {
  database = snowflake_database.main.name
  name     = "STAGING"
  comment  = "Staging layer — dbt views"
}

resource "snowflake_schema" "core" {
  database = snowflake_database.main.name
  name     = "CORE"
  comment  = "Core star schema — facts and dimensions (service orders)"
}

resource "snowflake_schema" "insurance" {
  database = snowflake_database.main.name
  name     = "INSURANCE"
  comment  = "Insurance claims star schema"
}

# ──────────────────────────────────────────────
# Warehouse
# ──────────────────────────────────────────────
resource "snowflake_warehouse" "main" {
  name           = var.warehouse_name
  warehouse_size = "X-Small"
  auto_suspend   = 60    # Suspend after 1 min idle — cost saving
  auto_resume    = true
  comment        = "POC warehouse — XS for cost control"
}

# ──────────────────────────────────────────────
# Storage Integration — S3 access for Snowpipe
# ──────────────────────────────────────────────
resource "snowflake_storage_integration" "s3" {
  name    = upper(replace("${var.project_name}_s3_integration", "-", "_"))
  type    = "EXTERNAL_STAGE"
  enabled = true

  storage_provider     = "S3"
  storage_allowed_locations = [
    "s3://${replace(var.s3_bucket_analytics_arn, "arn:aws:s3:::", "")}/"
  ]
  storage_aws_role_arn = var.aws_iam_role_arn

  comment = "S3 integration for Snowpipe — analytics bucket"
}

# ──────────────────────────────────────────────
# Stage — points to S3 analytics bucket
# ──────────────────────────────────────────────
resource "snowflake_stage" "analytics" {
  database            = snowflake_database.main.name
  schema              = snowflake_schema.raw.name
  name                = "STG_S3_ANALYTICS"
  url                 = "s3://${replace(var.s3_bucket_analytics_arn, "arn:aws:s3:::", "")}/"
  storage_integration = snowflake_storage_integration.s3.name
  file_format         = "TYPE = PARQUET"
  comment             = "External stage pointing to S3 analytics bucket"
}

# ──────────────────────────────────────────────
# Snowpipe — Service Orders
# ──────────────────────────────────────────────
resource "snowflake_pipe" "service_orders" {
  database = snowflake_database.main.name
  schema   = snowflake_schema.raw.name
  name     = "PIPE_SERVICE_ORDERS"
  comment  = "Auto-ingest service orders from S3 analytics"

  copy_statement = <<-SQL
    COPY INTO ${snowflake_database.main.name}.${snowflake_schema.raw.name}.RAW_SERVICE_ORDERS
    FROM @${snowflake_database.main.name}.${snowflake_schema.raw.name}.${snowflake_stage.analytics.name}/service_orders/
    FILE_FORMAT = (TYPE = PARQUET)
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  SQL

  auto_ingest = true
}

# ──────────────────────────────────────────────
# Snowpipe — Claims
# ──────────────────────────────────────────────
resource "snowflake_pipe" "claims" {
  database = snowflake_database.main.name
  schema   = snowflake_schema.raw.name
  name     = "PIPE_CLAIMS"
  comment  = "Auto-ingest insurance claims from S3 analytics"

  copy_statement = <<-SQL
    COPY INTO ${snowflake_database.main.name}.${snowflake_schema.raw.name}.RAW_CLAIMS
    FROM @${snowflake_database.main.name}.${snowflake_schema.raw.name}.${snowflake_stage.analytics.name}/claims/
    FILE_FORMAT = (TYPE = PARQUET)
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  SQL

  auto_ingest = true
}

# ──────────────────────────────────────────────
# Raw tables (landing for Snowpipe)
# ──────────────────────────────────────────────
resource "snowflake_table" "raw_service_orders" {
  database = snowflake_database.main.name
  schema   = snowflake_schema.raw.name
  name     = "RAW_SERVICE_ORDERS"

  column {
    name = "WORK_ORDER_ID"
    type = "VARCHAR(50)"
  }
  column {
    name = "CREATED_AT"
    type = "TIMESTAMP_NTZ"
  }
  column {
    name = "UPDATED_AT"
    type = "TIMESTAMP_NTZ"
  }
  column {
    name = "STATUS"
    type = "VARCHAR(20)"
  }
  column {
    name = "SERVICE_CENTRE_ID"
    type = "VARCHAR(20)"
  }
  column {
    name = "BRAND"
    type = "VARCHAR(30)"
  }
  column {
    name = "PROVINCE"
    type = "VARCHAR(2)"
  }
  column {
    name = "TECHNICIAN_ID"
    type = "VARCHAR(20)"
  }
  column {
    name = "CUSTOMER_ID"
    type = "VARCHAR(64)"
  }
  column {
    name = "VEHICLE_VIN"
    type = "VARCHAR(64)"
  }
  column {
    name = "GLASS_TYPE"
    type = "VARCHAR(20)"
  }
  column {
    name = "SERVICE_TYPE"
    type = "VARCHAR(10)"
  }
  column {
    name = "ADAS_REQUIRED"
    type = "BOOLEAN"
  }
  column {
    name = "JOB_DURATION_MINUTES"
    type = "NUMBER(10,0)"
  }
  column {
    name = "AMOUNT_CHARGED_CAD"
    type = "NUMBER(10,2)"
  }
  column {
    name = "PAYMENT_TYPE"
    type = "VARCHAR(15)"
  }
  column {
    name = "INSURER_CODE"
    type = "VARCHAR(20)"
  }
  column {
    name = "LOADED_AT"
    type = "TIMESTAMP_NTZ"
    default {
      expression = "CURRENT_TIMESTAMP()"
    }
  }
}

resource "snowflake_table" "raw_claims" {
  database = snowflake_database.main.name
  schema   = snowflake_schema.raw.name
  name     = "RAW_CLAIMS"

  column {
    name = "CLAIM_ID"
    type = "VARCHAR(50)"
  }
  column {
    name = "WORK_ORDER_ID"
    type = "VARCHAR(50)"
  }
  column {
    name = "FNOL_TIMESTAMP"
    type = "TIMESTAMP_NTZ"
  }
  column {
    name = "STATUS"
    type = "VARCHAR(20)"
  }
  column {
    name = "INSURER_CODE"
    type = "VARCHAR(20)"
  }
  column {
    name = "POLICY_NUMBER"
    type = "VARCHAR(64)"
  }
  column {
    name = "CUSTOMER_ID"
    type = "VARCHAR(64)"
  }
  column {
    name = "DEDUCTIBLE_CAD"
    type = "NUMBER(10,2)"
  }
  column {
    name = "CLAIM_AMOUNT_CAD"
    type = "NUMBER(10,2)"
  }
  column {
    name = "APPROVED_AMOUNT_CAD"
    type = "NUMBER(10,2)"
  }
  column {
    name = "GLASS_TYPE"
    type = "VARCHAR(20)"
  }
  column {
    name = "SERVICE_TYPE"
    type = "VARCHAR(10)"
  }
  column {
    name = "GLASS_OEM_OR_OEQ"
    type = "VARCHAR(5)"
  }
  column {
    name = "ADAS_RECALIBRATION"
    type = "BOOLEAN"
  }
  column {
    name = "PROVINCE"
    type = "VARCHAR(2)"
  }
  column {
    name = "FRAUD_FLAG"
    type = "BOOLEAN"
  }
  column {
    name = "DAYS_TO_APPROVAL"
    type = "NUMBER(5,0)"
  }
  column {
    name = "DAYS_TO_SETTLEMENT"
    type = "NUMBER(5,0)"
  }
  column {
    name = "LOADED_AT"
    type = "TIMESTAMP_NTZ"
    default {
      expression = "CURRENT_TIMESTAMP()"
    }
  }
}
