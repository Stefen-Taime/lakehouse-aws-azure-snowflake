variable "project_name" {
  type = string
}

variable "environment" {
  type = string
}

variable "aws_region" {
  type = string
}

variable "snowflake_storage_aws_iam_user_arn" {
  description = "Snowflake storage integration IAM user ARN"
  type        = string
  default     = "*"
}

variable "snowflake_storage_aws_external_id" {
  description = "Snowflake storage integration external ID"
  type        = string
  default     = "vitrex_poc_snowpipe"
}
