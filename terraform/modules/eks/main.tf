locals {
  prefix       = "${var.project_name}-${var.environment}"
  cluster_name = "${local.prefix}-eks"
}

# ──────────────────────────────────────────────
# EKS Cluster
# ──────────────────────────────────────────────
module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.0"

  cluster_name    = local.cluster_name
  cluster_version = "1.29"

  vpc_id     = var.vpc_id
  subnet_ids = var.private_subnet_ids

  cluster_endpoint_public_access           = true  # POC — restrict in production
  enable_cluster_creator_admin_permissions = true

  eks_managed_node_groups = {
    default = {
      instance_types = [var.node_instance_type]
      min_size       = var.node_count
      max_size       = var.node_count + 1
      desired_size   = var.node_count

      labels = {
        Environment = var.environment
      }
    }
  }

  tags = {
    Project     = var.project_name
    Environment = var.environment
  }
}

# ──────────────────────────────────────────────
# Kubernetes namespace
# ──────────────────────────────────────────────
resource "kubernetes_namespace" "data_platform" {
  metadata {
    name = "data-platform"
    labels = {
      project = var.project_name
    }
  }

  depends_on = [module.eks]
}

# ──────────────────────────────────────────────
# Kubernetes secret — Snowflake credentials
# ──────────────────────────────────────────────
resource "kubernetes_secret" "snowflake" {
  metadata {
    name      = "snowflake-credentials"
    namespace = kubernetes_namespace.data_platform.metadata[0].name
  }

  data = {
    SNOWFLAKE_ACCOUNT   = var.snowflake_account
    SNOWFLAKE_USER      = var.snowflake_user
    SNOWFLAKE_PASSWORD  = var.snowflake_password
    SNOWFLAKE_WAREHOUSE = var.snowflake_warehouse
    SNOWFLAKE_DATABASE  = "VITREX_POC"
    SNOWFLAKE_ROLE      = "SYSADMIN"
  }

  depends_on = [kubernetes_namespace.data_platform]
}

# ──────────────────────────────────────────────
# Dagster — Helm release
# ──────────────────────────────────────────────
resource "helm_release" "dagster" {
  name       = "dagster"
  repository = "https://dagster-io.github.io/helm"
  chart      = "dagster"
  version    = "1.7.0"
  namespace  = kubernetes_namespace.data_platform.metadata[0].name

  disable_openapi_validation = true

  values = [
    yamlencode({
      dagsterWebserver = {
        replicaCount = 1
        service = {
          type = "LoadBalancer"
        }
      }

      dagsterDaemon = {
        enabled = true
      }

      postgresql = {
        enabled = true
        postgresqlPassword = var.dagster_postgresql_password
      }

      runLauncher = {
        type = "K8sRunLauncher"
        config = {
          k8sRunLauncher = {
            envSecrets = [
              { name = "snowflake-credentials" }
            ]
          }
        }
      }
    })
  ]

  depends_on = [
    module.eks,
    kubernetes_namespace.data_platform,
    kubernetes_secret.snowflake
  ]
}

# ──────────────────────────────────────────────
# Metabase — Helm release
# ──────────────────────────────────────────────
resource "helm_release" "metabase" {
  name       = "metabase"
  repository = "https://pmint93.github.io/helm-charts"
  chart      = "metabase"
  version    = "2.4.0"
  namespace  = kubernetes_namespace.data_platform.metadata[0].name

  values = [
    yamlencode({
      replicaCount = 1

      service = {
        type = "LoadBalancer"
      }

      database = {
        type = "h2"  # Embedded DB — sufficient for POC
      }

      # Metabase env vars for auto-setup
      extraEnv = [
        {
          name  = "MB_SETUP_TOKEN"
          value = var.metabase_setup_token
        }
      ]

      resources = {
        requests = {
          cpu    = "500m"
          memory = "1Gi"
        }
        limits = {
          cpu    = "1000m"
          memory = "2Gi"
        }
      }
    })
  ]

  depends_on = [
    module.eks,
    kubernetes_namespace.data_platform
  ]
}
