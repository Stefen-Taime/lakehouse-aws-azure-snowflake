output "s3_bucket_raw" {
  description = "S3 bucket for raw data"
  value       = module.aws.s3_bucket_raw_name
}

output "s3_bucket_stage" {
  description = "S3 bucket for stage data"
  value       = module.aws.s3_bucket_stage_name
}

output "s3_bucket_analytics" {
  description = "S3 bucket for analytics data"
  value       = module.aws.s3_bucket_analytics_name
}

output "adf_name" {
  description = "Azure Data Factory name"
  value       = module.azure.adf_name
}

output "eks_cluster_name" {
  description = "EKS cluster name"
  value       = module.eks.cluster_name
}

output "eks_cluster_endpoint" {
  description = "EKS cluster endpoint"
  value       = module.eks.cluster_endpoint
}

output "snowflake_database" {
  description = "Snowflake database name"
  value       = module.snowflake.database_name
}

output "metabase_url" {
  description = "Metabase URL (via LoadBalancer)"
  value       = module.eks.metabase_url
}

output "dagster_url" {
  description = "Dagster webserver URL (via LoadBalancer)"
  value       = module.eks.dagster_url
}

output "azure_storage_account_name" {
  description = "Azure Storage Account name for staging"
  value       = module.azure.storage_account_name
}

output "azure_storage_connection_string" {
  description = "Azure Storage connection string for generators"
  value       = module.azure.storage_account_connection_string
  sensitive   = true
}
