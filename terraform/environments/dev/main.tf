# ──────────────────────────────────────────────
# AWS — S3, Glue, IAM, Athena
# ──────────────────────────────────────────────
module "aws" {
  source = "../../modules/aws"

  project_name = var.project_name
  environment  = var.environment
  aws_region   = var.aws_region

  # Snowflake storage integration IAM — for Snowpipe trust policy
  # These values come from `terraform output` after the storage integration is created
  # Then re-applied to tighten the trust policy. Initial apply uses default "*".
  snowflake_storage_aws_iam_user_arn = var.snowflake_storage_aws_iam_user_arn
  snowflake_storage_aws_external_id  = var.snowflake_storage_aws_external_id
}

# ──────────────────────────────────────────────
# Azure — ADF, Pipelines, Linked Services
# ──────────────────────────────────────────────
module "azure" {
  source = "../../modules/azure"

  project_name              = var.project_name
  environment               = var.environment
  location                  = var.azure_location
  resource_group_name       = var.azure_resource_group_name
  s3_bucket_raw_arn         = module.aws.s3_bucket_raw_arn
  aws_access_key_id         = module.aws.adf_user_access_key_id
  aws_secret_access_key     = module.aws.adf_user_secret_access_key
}

# ──────────────────────────────────────────────
# EKS — Dagster + Metabase
# ──────────────────────────────────────────────
module "eks" {
  source = "../../modules/eks"

  project_name       = var.project_name
  environment        = var.environment
  aws_region         = var.aws_region
  node_instance_type = var.eks_node_instance_type
  node_count         = var.eks_node_count
  vpc_id             = module.aws.vpc_id
  private_subnet_ids = module.aws.private_subnet_ids

  # Metabase → Snowflake connection
  snowflake_account   = var.snowflake_account
  snowflake_user      = var.snowflake_user
  snowflake_password  = var.snowflake_password
  snowflake_warehouse = var.snowflake_warehouse

  # Sensitive values — from tfvars
  dagster_postgresql_password = var.dagster_postgresql_password
  metabase_setup_token        = var.metabase_setup_token
}

# ──────────────────────────────────────────────
# Snowflake — Database, Schemas, Warehouse, Snowpipe
# ──────────────────────────────────────────────
module "snowflake" {
  source = "../../modules/snowflake"

  project_name      = var.project_name
  environment       = var.environment
  warehouse_name    = var.snowflake_warehouse
  s3_bucket_analytics_arn = module.aws.s3_bucket_analytics_arn
  aws_iam_role_arn  = module.aws.snowpipe_role_arn
}
