output "s3_bucket_raw_arn" {
  value = aws_s3_bucket.raw.arn
}

output "s3_bucket_raw_name" {
  value = aws_s3_bucket.raw.id
}

output "s3_bucket_stage_name" {
  value = aws_s3_bucket.stage.id
}

output "s3_bucket_analytics_arn" {
  value = aws_s3_bucket.analytics.arn
}

output "s3_bucket_analytics_name" {
  value = aws_s3_bucket.analytics.id
}

output "glue_database_name" {
  value = aws_glue_catalog_database.vitrex.name
}

output "glue_role_arn" {
  value = aws_iam_role.glue.arn
}

output "adf_user_access_key_id" {
  value     = aws_iam_access_key.adf.id
  sensitive = true
}

output "adf_user_secret_access_key" {
  value     = aws_iam_access_key.adf.secret
  sensitive = true
}

output "snowpipe_role_arn" {
  value = aws_iam_role.snowpipe.arn
}

output "sqs_queue_arn" {
  value = aws_sqs_queue.snowpipe_notifications.arn
}

output "vpc_id" {
  value = module.vpc.vpc_id
}

output "private_subnet_ids" {
  value = module.vpc.private_subnets
}

output "athena_workgroup" {
  value = aws_athena_workgroup.vitrex.name
}
