# ──────────────────────────────────────────────
# Global
# ──────────────────────────────────────────────
variable "project_name" {
  description = "Project name used for resource naming"
  type        = string
  default     = "vitrex-poc"
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "dev"
}

# ──────────────────────────────────────────────
# AWS
# ──────────────────────────────────────────────
variable "aws_region" {
  description = "AWS region — ca-central-1 for Canada compliance"
  type        = string
  default     = "ca-central-1"
}

# ──────────────────────────────────────────────
# Azure
# ──────────────────────────────────────────────
variable "azure_location" {
  description = "Azure region — Canada Central for Loi 25 compliance"
  type        = string
  default     = "canadacentral"
}

variable "azure_resource_group_name" {
  description = "Azure resource group name"
  type        = string
  default     = "rg-vitrex-poc-dev"
}

# ──────────────────────────────────────────────
# Snowflake
# ──────────────────────────────────────────────
variable "snowflake_account" {
  description = "Snowflake account identifier"
  type        = string
}

variable "snowflake_user" {
  description = "Snowflake user"
  type        = string
}

variable "snowflake_password" {
  description = "Snowflake password"
  type        = string
  sensitive   = true
}

variable "snowflake_role" {
  description = "Snowflake role"
  type        = string
  default     = "ACCOUNTADMIN"
}

variable "snowflake_warehouse" {
  description = "Snowflake warehouse name"
  type        = string
  default     = "VITREX_WH_XS"
}

# ──────────────────────────────────────────────
# Snowflake Storage Integration (populated after first apply)
# ──────────────────────────────────────────────
variable "snowflake_storage_aws_iam_user_arn" {
  description = "Snowflake storage integration IAM user ARN (from DESCRIBE INTEGRATION)"
  type        = string
  default     = "*"
}

variable "snowflake_storage_aws_external_id" {
  description = "Snowflake storage integration external ID (from DESCRIBE INTEGRATION)"
  type        = string
  default     = "vitrex_poc_snowpipe"
}

# ──────────────────────────────────────────────
# EKS
# ──────────────────────────────────────────────
variable "dagster_postgresql_password" {
  description = "PostgreSQL password for Dagster metadata store"
  type        = string
  sensitive   = true
}

variable "metabase_setup_token" {
  description = "Metabase initial setup token"
  type        = string
  sensitive   = true
}

variable "eks_node_instance_type" {
  description = "EC2 instance type for EKS worker nodes"
  type        = string
  default     = "t3.medium"
}

variable "eks_node_count" {
  description = "Number of EKS worker nodes"
  type        = number
  default     = 2
}
