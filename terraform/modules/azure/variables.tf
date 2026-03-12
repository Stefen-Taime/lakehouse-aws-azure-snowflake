variable "project_name" {
  type = string
}

variable "environment" {
  type = string
}

variable "location" {
  type = string
}

variable "resource_group_name" {
  type = string
}

variable "s3_bucket_raw_arn" {
  description = "ARN of the S3 raw bucket for ADF linked service"
  type        = string
}

variable "aws_access_key_id" {
  description = "AWS access key for ADF to write to S3"
  type        = string
  sensitive   = true
}

variable "aws_secret_access_key" {
  description = "AWS secret key for ADF to write to S3"
  type        = string
  sensitive   = true
}
