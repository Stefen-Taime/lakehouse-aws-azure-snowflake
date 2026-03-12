output "database_name" {
  value = snowflake_database.main.name
}

output "warehouse_name" {
  value = snowflake_warehouse.main.name
}

output "storage_integration_name" {
  value = snowflake_storage_integration.s3.name
}

output "snowpipe_service_orders_name" {
  value = snowflake_pipe.service_orders.name
}

output "snowpipe_claims_name" {
  value = snowflake_pipe.claims.name
}

output "storage_aws_iam_user_arn" {
  value = snowflake_storage_integration.s3.storage_aws_iam_user_arn
}

output "storage_aws_external_id" {
  value = snowflake_storage_integration.s3.storage_aws_external_id
}
