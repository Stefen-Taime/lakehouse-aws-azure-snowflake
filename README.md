# Vitrex Canada — POC Data Lake Migration

**Stack** : Dual-cloud ADF Azure + AWS Glue + Apache Iceberg + Snowflake
**Contrat** : 12+ mois via Nexum | **Version** : 1.0 | **Date** : Mars 2026

---

## Contexte

Vitrex Canada opere 325+ centres de service (QuickGlass, ClearView, PrimeAuto Glass) a travers 10 provinces canadiennes, traitant ~600-800K jobs/an.

Le systeme actuel (SQL Server on-prem + SSIS) presente des limitations critiques :
- Donnees en **J+1** — impossible de reagir en temps reel aux pics (tempete de grele, degel)
- **SSIS fragile** — packages C# peu documentes, chaque modification est risquee
- **Non-conforme** au standard Vitrex International (AWS + Snowflake)
- **Non-conforme Loi 25 Quebec** — aucun mecanisme PII, masquage ou tracabilite

Ce POC demontre la viabilite technique d'une migration vers une architecture data lake moderne dual-cloud.

---

## Architecture

```
LOCAL (machine developpeur)
├── Go Simulator ──────── Service Orders (flux continu, 15min)
├── Python Generator ──── Insurance Claims (batch quotidien)
└── Terraform ─────────── Provisionne toute l'infrastructure

─────────────────── AZURE ─────────────────────────
Storage Account ────── Blob containers (staging zone)
    ↑ Generateurs ecrivent ici (simule source on-prem)
ADF Pipeline #1 ──── Schedule 15min ──── Azure Function → S3 Raw
ADF Pipeline #2 ──── Schedule quotidien ── Azure Function → S3 Raw
Azure Function ────── blob_to_s3 (transfert Blob → S3)

─────────────────── AWS ───────────────────────────
S3 Raw ──────────── JSON brut, immutable, partitionne date/heure
    ↓  Glue Job #1 (SDLF Layer 0→1)
S3 Stage ────────── Iceberg table — MERGE INTO + PII masque SHA-256
    ↓  Glue Job #2 (SDLF Layer 1→2)
S3 Analytics ────── Iceberg table — enrichi pour analytics
    ↓
Glue Data Catalog ── Tags PII colonnes sensibles
    ↓
Athena ──────────── Validation qualite + time travel audit Loi 25
    ↓
Snowpipe ────────── Ingestion continue vers Snowflake

─────────────────── EKS ───────────────────────────
Dagster ─────────── Orchestration — lance dbt toutes les heures
Metabase ────────── Dashboard KPIs — connecte a Snowflake

─────────────────── SNOWFLAKE ─────────────────────
RAW schema ──────── Tables brutes (Snowpipe)
    ↓  dbt (orchestre par Dagster)
STAGING schema ──── Views de staging
CORE schema ─────── fact_service_orders + dimensions
INSURANCE schema ── fact_claims + dim_insurer
    ↓
Metabase ────────── Dashboard KPIs operationnels
```

---

## Domaines de donnees

### Service Orders
Toutes les interventions de reparation et remplacement de vitres. Flux continu toutes les 15 minutes.

Cycle de vie : `SCHEDULED → IN_PROGRESS → COMPLETED | CANCELLED | ESCALATED`

### Insurance Claims
Reconciliation financiere avec les 200+ partenaires assureurs. Batch quotidien J+1.

Cycle de vie : `OPEN → APPROVED → COMPLETED → INVOICE_SUBMITTED → SETTLED | REJECTED | DISPUTED`

---

## Structure du projet

```
data-architect/
├── terraform/                     Infrastructure as Code
│   ├── environments/dev/          Configuration dev (providers, variables, main)
│   └── modules/
│       ├── aws/                   S3, Glue, IAM, Athena, VPC, SQS
│       ├── azure/                 Storage Account, ADF, pipelines, Azure Function
│       ├── eks/                   EKS cluster, Dagster (Helm), Metabase (Helm)
│       └── snowflake/             Database, schemas, warehouse, Snowpipe, tables
│
├── simulator/                     Go — Generateur Service Orders
│   ├── cmd/main.go                Point d'entree, goroutines, upload S3
│   ├── go.mod                     Dependances Go
│   └── scenarios.yaml             Distributions calibrees (brands, provinces, saisons)
│
├── generator/                     Python — Generateur Insurance Claims
│   ├── main.py                    Batch quotidien : Blob staging → S3 Raw (dual-cloud)
│   └── requirements.txt           Dependances Python (azure-storage-blob, boto3, pyyaml)
│
├── scripts/                       Azure Function — Blob to S3 transfer
│   ├── function_app.py            HTTP trigger (v2 model) appele par ADF
│   ├── host.json                  Configuration runtime Azure Functions
│   └── requirements.txt           Dependances Function (azure-functions, boto3)
│
├── glue/                          AWS Glue SDLF
│   ├── raw_to_stage/              Job #1 : PII SHA-256, quality checks, Iceberg
│   └── stage_to_analytics/        Job #2 : enrichissement, colonnes analytics
│
├── athena/                        Validation qualite + Loi 25
│   ├── quality_checks.sql         8 controles (volume, ratios, doublons, PII)
│   └── time_travel.sql            Audit snapshots, J-7, idempotence
│
├── dbt/vitrex/                    Transformations star schema
│   ├── models/staging/            stg_service_orders, stg_claims
│   ├── models/marts/core/         fact_service_orders, dim_date/centre/technician/vehicle
│   ├── models/marts/insurance/    fact_claims, dim_insurer
│   └── tests/                     amount_positive, fraud_rate
│
├── dagster/                       Orchestration
│   └── vitrex_pipeline/           dbt assets, schedule horaire
│
├── metabase/dashboards/           Auto-setup via API Metabase
│   └── setup.py                   8 KPI cards preconfigures
│
├── Makefile                       Commandes raccourcies
├── .env.example                   Variables d'environnement (template)
├── .gitignore                     Exclusions Git
└── prd.md                         Product Requirements Document
```

---

## Prerequis

- **Terraform** >= 1.5
- **Go** >= 1.22
- **Python** >= 3.11
- **dbt-core** + **dbt-snowflake**
- **AWS CLI** configure (`aws configure`)
- **Azure CLI** connecte (`az login`)
- **Compte Snowflake** existant
- **kubectl** pour interagir avec EKS

---

## Deploiement en 30 minutes

### Etape 1 — Configuration des credentials (5 min)

```bash
# Copier le template
cp .env.example .env

# Remplir les valeurs dans .env
# AWS : depuis aws configure ou IAM console
# Azure : depuis az account show
# Snowflake : account, user, password

# Charger les variables
source .env
```

Copier aussi le fichier Terraform :
```bash
cp terraform/environments/dev/terraform.tfvars.example terraform/environments/dev/terraform.tfvars
# Remplir snowflake_account, snowflake_user, snowflake_password
```

### Etape 2 — Provisionner l'infrastructure (15 min)

```bash
make init    # terraform init
make plan    # terraform plan — verifier les ressources
make apply   # terraform apply — provisionner AWS + Azure + EKS + Snowflake
```

Cela cree :
- 3 buckets S3 (raw, stage, analytics)
- 2 Glue jobs + triggers
- Azure Storage Account + 2 Blob containers (staging)
- Azure Function App (blob_to_s3 transfer)
- ADF + 2 pipelines + Azure Function Activity + triggers
- EKS cluster + Dagster + Metabase
- Snowflake database, schemas, warehouse, Snowpipe

### Etape 3 — Configurer kubectl pour EKS (2 min)

```bash
aws eks update-kubeconfig --name vitrex-poc-dev-eks --region ca-central-1
kubectl get pods -n data-platform   # Verifier Dagster + Metabase
```

### Etape 4 — Lancer les generateurs de donnees (2 min)

```bash
# Terminal 1 — Service Orders (flux continu)
make simulate

# Terminal 2 — Insurance Claims (batch quotidien)
# Necessite la connection string Azure Blob Storage
export AZURE_STORAGE_CONNECTION_STRING=$(terraform -chdir=terraform/environments/dev output -raw azure_storage_connection_string)
make generate
```

Le generateur Python ecrit en 2 etapes :
1. **Azure Blob** (staging) — simule la source on-prem/Azure
2. **S3 Raw** (destination) — simule le transfert ADF Blob → S3

> **Note** : Le connecteur S3 d'ADF est source-only (pas de sink S3).
> En production, ADF orchestre un Azure Function Activity qui execute le transfert Blob → S3.

### Etape 5 — Lancer dbt (3 min)

```bash
cd dbt/vitrex
dbt deps      # Installer dbt_utils
dbt run       # Creer les tables star schema dans Snowflake
dbt test      # Valider les tests qualite
```

### Etape 6 — Configurer Metabase (3 min)

```bash
# Recuperer l'URL du LoadBalancer Metabase
METABASE_URL=$(kubectl get svc -n data-platform metabase -o jsonpath='{.status.loadBalancer.ingress[0].hostname}')

# Auto-setup : connexion Snowflake + dashboard KPIs
cd metabase/dashboards
pip install requests
python setup.py --metabase-url http://$METABASE_URL:3000
```

---

## Commandes utiles

| Commande | Description |
|---|---|
| `make help` | Afficher toutes les commandes |
| `make init` | Terraform init |
| `make plan` | Terraform plan |
| `make apply` | Terraform apply |
| `make destroy` | Terraform destroy (nettoyage complet) |
| `make simulate` | Lancer le simulateur Go (service orders) |
| `make generate` | Lancer le generateur Python (claims) |
| `make dbt-run` | Executer les modeles dbt |
| `make dbt-test` | Executer les tests dbt |
| `make dagster-dev` | Lancer Dagster en mode dev local |

---

## Gouvernance — Loi 25

Le POC implemente les mecanismes suivants pour la conformite Loi 25 du Quebec :

| Mecanisme | Implementation |
|---|---|
| **Classification PII** | Tags PII dans Glue Data Catalog (customer_id, vehicle_vin, policy_number) |
| **Masquage dynamique** | SHA-256 hash applique dans Glue Job #1 (Raw → Stage) |
| **Tracabilite des acces** | Iceberg time travel — snapshots conserves 90+ jours |
| **Droit a l'effacement** | UPDATE + nouveau snapshot Iceberg, donnees masquees dans Analytics |
| **Audit** | Requetes Athena time travel : `SELECT * FOR TIMESTAMP AS OF` |

---

## Couts estimes (POC)

| Composant | Configuration | Cout/heure |
|---|---|---|
| ADF Azure | 2 pipelines, Azure Function Activity | ~$0.20 |
| Azure Storage | Storage Account LRS + 2 containers | ~$0.02 |
| Azure Function | Consumption plan (Y1), blob_to_s3 | ~$0.01 |
| AWS Glue | 2 jobs x 2 DPU x G.1X | ~$0.44 |
| S3 | 3 buckets (~10 GB) | ~$0.05 |
| Athena | ~50 requetes/jour | ~$0.05 |
| EKS | 2x t3.medium + control plane | ~$0.30 |
| Snowflake | XS Warehouse, Snowpipe | ~$0.60 |
| **TOTAL** | | **~$1.67/heure** |

Pour arreter les couts : `make destroy`

---

## Credentials

**Zero credential en dur.** Tout passe par :

| Service | Methode |
|---|---|
| AWS | `aws configure` ou env vars `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` |
| Azure | `az login` ou env vars `ARM_SUBSCRIPTION_ID` / `ARM_CLIENT_ID` / `ARM_CLIENT_SECRET` |
| Azure Storage | `AZURE_STORAGE_CONNECTION_STRING` (terraform output) |
| Snowflake | Env vars `SNOWFLAKE_ACCOUNT` / `SNOWFLAKE_USER` / `SNOWFLAKE_PASSWORD` |
| Metabase | Env vars `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` |

---

## KPIs du Dashboard

### Operationnels (Service Orders)
- Jobs completes aujourd'hui
- Taux de completion
- Revenus par province
- Ratio reparation vs remplacement
- Montant moyen ADAS vs standard

### Assurance (Claims)
- Claims ouverts en attente
- Delai moyen settlement par assureur
- Taux fraude detectee

---

## Nettoyage

```bash
make destroy   # Supprime toute l'infrastructure cloud
```

Cela detruit tous les buckets S3, le cluster EKS, les jobs Glue, ADF, et les objets Snowflake. Les donnees sont perdues definitivement.
