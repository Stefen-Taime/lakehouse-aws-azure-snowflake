output "cluster_name" {
  value = module.eks.cluster_name
}

output "cluster_endpoint" {
  value = module.eks.cluster_endpoint
}

output "cluster_ca_certificate" {
  value = module.eks.cluster_certificate_authority_data
}

output "cluster_token" {
  value     = data.aws_eks_cluster_auth.main.token
  sensitive = true
}

output "dagster_url" {
  description = "Dagster webserver URL — available after LoadBalancer provisioning"
  value       = "kubectl get svc -n data-platform dagster-dagster-webserver -o jsonpath='{.status.loadBalancer.ingress[0].hostname}'"
}

output "metabase_url" {
  description = "Metabase URL — available after LoadBalancer provisioning"
  value       = "kubectl get svc -n data-platform metabase -o jsonpath='{.status.loadBalancer.ingress[0].hostname}'"
}

# ──────────────────────────────────────────────
# Data source for cluster auth token
# ──────────────────────────────────────────────
data "aws_eks_cluster_auth" "main" {
  name = module.eks.cluster_name
}
