locals {
  prefix = "${var.project_name}-${var.environment}"
  # Storage account names: lowercase, no hyphens, max 24 chars
  storage_account_name = substr(replace("${var.project_name}${var.environment}stg", "-", ""), 0, 24)
  func_app_name        = substr(replace("${local.prefix}-func", "-", ""), 0, 32)
}

# ──────────────────────────────────────────────
# Resource Group
# ──────────────────────────────────────────────
resource "azurerm_resource_group" "main" {
  name     = var.resource_group_name
  location = var.location

  tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

# ──────────────────────────────────────────────
# Azure Storage Account — staging zone for generators
# ──────────────────────────────────────────────
resource "azurerm_storage_account" "staging" {
  name                     = local.storage_account_name
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_tier             = "Standard"
  account_replication_type = "LRS"

  tags = {
    Project     = var.project_name
    Environment = var.environment
  }
}

resource "azurerm_storage_container" "service_orders" {
  name                  = "service-orders-staging"
  storage_account_name  = azurerm_storage_account.staging.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "claims" {
  name                  = "claims-staging"
  storage_account_name  = azurerm_storage_account.staging.name
  container_access_type = "private"
}

# ──────────────────────────────────────────────
# Azure Function App — Blob to S3 transfer
# ADF S3 connector is source-only, so we use
# an Azure Function to copy Blob → S3.
# ──────────────────────────────────────────────
resource "azurerm_service_plan" "functions" {
  name                = "${local.prefix}-func-plan"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  os_type             = "Linux"
  sku_name            = "Y1" # Consumption plan

  tags = {
    Project     = var.project_name
    Environment = var.environment
  }
}

resource "azurerm_linux_function_app" "blob_to_s3" {
  name                = local.func_app_name
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  service_plan_id     = azurerm_service_plan.functions.id

  storage_account_name       = azurerm_storage_account.staging.name
  storage_account_access_key = azurerm_storage_account.staging.primary_access_key

  site_config {
    application_stack {
      python_version = "3.11"
    }
  }

  app_settings = {
    "AZURE_STORAGE_CONNECTION_STRING" = azurerm_storage_account.staging.primary_connection_string
    "AWS_ACCESS_KEY_ID"               = var.aws_access_key_id
    "AWS_SECRET_ACCESS_KEY"           = var.aws_secret_access_key
    "AWS_REGION"                      = "ca-central-1"
    "AzureWebJobsFeatureFlags"        = "EnableWorkerIndexing"
  }

  tags = {
    Project     = var.project_name
    Environment = var.environment
  }
}

# ──────────────────────────────────────────────
# Azure Data Factory
# ──────────────────────────────────────────────
resource "azurerm_data_factory" "main" {
  name                = replace("${local.prefix}-adf", "-", "")
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name

  identity {
    type = "SystemAssigned"
  }

  tags = {
    Project     = var.project_name
    Environment = var.environment
  }
}

# ──────────────────────────────────────────────
# Linked Service — Azure Function (Blob → S3 transfer)
# ──────────────────────────────────────────────
resource "azurerm_data_factory_linked_custom_service" "azure_function" {
  name            = "ls_azure_function_blob_to_s3"
  data_factory_id = azurerm_data_factory.main.id
  type            = "AzureFunction"

  type_properties_json = jsonencode({
    functionAppUrl = "https://${azurerm_linux_function_app.blob_to_s3.default_hostname}"
    functionKey = {
      type  = "SecureString"
      value = data.azurerm_function_app_host_keys.blob_to_s3.default_function_key
    }
    authentication = "Anonymous"
  })
}

data "azurerm_function_app_host_keys" "blob_to_s3" {
  name                = azurerm_linux_function_app.blob_to_s3.name
  resource_group_name = azurerm_resource_group.main.name
}

# ──────────────────────────────────────────────
# Linked Service — Azure Blob Storage (for datasets)
# ──────────────────────────────────────────────
resource "azurerm_data_factory_linked_service_azure_blob_storage" "staging" {
  name              = "ls_blob_staging"
  data_factory_id   = azurerm_data_factory.main.id
  connection_string = azurerm_storage_account.staging.primary_connection_string
}

# ──────────────────────────────────────────────
# Pipeline #1 — Service Orders: Blob → Azure Function → S3
# ──────────────────────────────────────────────
resource "azurerm_data_factory_pipeline" "service_orders" {
  name            = "pl_ingest_service_orders"
  data_factory_id = azurerm_data_factory.main.id

  activities_json = jsonencode([
    {
      name = "Transfer_ServiceOrders_to_S3"
      type = "AzureFunctionActivity"
      linkedServiceName = {
        referenceName = azurerm_data_factory_linked_custom_service.azure_function.name
        type          = "LinkedServiceReference"
      }
      typeProperties = {
        functionName = "blob_to_s3"
        method       = "POST"
        body = {
          value = "@json(concat('{\"container\":\"service-orders-staging\",\"prefix\":\"', formatDateTime(utcnow(), 'yyyy/MM/dd'), '\",\"s3_bucket\":\"${local.prefix}-raw\",\"s3_prefix\":\"service_orders\"}'))"
          type  = "Expression"
        }
      }
    }
  ])
}

# ──────────────────────────────────────────────
# Pipeline #2 — Insurance Claims: Blob → Azure Function → S3
# ──────────────────────────────────────────────
resource "azurerm_data_factory_pipeline" "claims" {
  name            = "pl_ingest_claims"
  data_factory_id = azurerm_data_factory.main.id

  activities_json = jsonencode([
    {
      name = "Transfer_Claims_to_S3"
      type = "AzureFunctionActivity"
      linkedServiceName = {
        referenceName = azurerm_data_factory_linked_custom_service.azure_function.name
        type          = "LinkedServiceReference"
      }
      typeProperties = {
        functionName = "blob_to_s3"
        method       = "POST"
        body = {
          value = "@json(concat('{\"container\":\"claims-staging\",\"prefix\":\"', formatDateTime(utcnow(), 'yyyy/MM/dd'), '\",\"s3_bucket\":\"${local.prefix}-raw\",\"s3_prefix\":\"claims\"}'))"
          type  = "Expression"
        }
      }
    }
  ])
}

# ──────────────────────────────────────────────
# Triggers
# ──────────────────────────────────────────────
resource "azurerm_data_factory_trigger_schedule" "service_orders_15min" {
  name            = "tr_service_orders_15min"
  data_factory_id = azurerm_data_factory.main.id
  pipeline_name   = azurerm_data_factory_pipeline.service_orders.name
  interval        = 15
  frequency       = "Minute"
  activated       = true
}

resource "azurerm_data_factory_trigger_schedule" "claims_daily" {
  name            = "tr_claims_daily"
  data_factory_id = azurerm_data_factory.main.id
  pipeline_name   = azurerm_data_factory_pipeline.claims.name
  interval        = 1
  frequency       = "Day"
  start_time      = "2026-03-12T00:00:00Z"
  activated       = true
}
