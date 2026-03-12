variable "project_name" {
  type = string
}

variable "environment" {
  type = string
}

variable "warehouse_name" {
  type    = string
  default = "VITREX_WH_XS"
}

variable "s3_bucket_analytics_arn" {
  type = string
}

variable "aws_iam_role_arn" {
  description = "IAM role ARN for Snowpipe to read from S3"
  type        = string
}
