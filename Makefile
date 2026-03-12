.PHONY: help init plan apply destroy simulate generate dbt-run dagster-up

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ──────────────────────────────────────────────
# Terraform
# ──────────────────────────────────────────────
init: ## Terraform init
	cd terraform/environments/dev && terraform init

plan: ## Terraform plan
	cd terraform/environments/dev && terraform plan

apply: ## Terraform apply
	cd terraform/environments/dev && terraform apply

destroy: ## Terraform destroy
	cd terraform/environments/dev && terraform destroy

# ──────────────────────────────────────────────
# Data Generators
# ──────────────────────────────────────────────
simulate: ## Run Go service orders simulator
	cd simulator && go run cmd/main.go

generate: ## Run Python insurance claims generator
	cd generator && python main.py

# ──────────────────────────────────────────────
# dbt
# ──────────────────────────────────────────────
dbt-run: ## Run dbt models
	cd dbt/vitrex && dbt run

dbt-test: ## Run dbt tests
	cd dbt/vitrex && dbt test

# ──────────────────────────────────────────────
# Dagster
# ──────────────────────────────────────────────
dagster-dev: ## Run Dagster locally (dev mode)
	cd dagster && dagster dev
