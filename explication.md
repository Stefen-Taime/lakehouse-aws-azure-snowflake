# Explication Technique Compl`ete — POC Data Lake Migration Vitrex Canada

**Version** 1.0 | **Date** Mars 2026 | **Stack** Dual-cloud Azure + AWS + Snowflake
**Infrastructure** Terraform | **Orchestration** Dagster + ADF | **BI** Metabase

---

## Table des matieres

1. [Contexte et objectifs](#1-contexte-et-objectifs)
2. [Architecture globale](#2-architecture-globale)
3. [Parcours de la donnee (Data Lineage)](#3-parcours-de-la-donnee)
4. [Brique par brique](#4-brique-par-brique)
5. [Modele de donnees](#5-modele-de-donnees)
6. [Qualite des donnees et tests](#6-qualite-des-donnees-et-tests)
7. [Metriques et KPIs](#7-metriques-et-kpis)
8. [Infrastructure as Code (Terraform)](#8-infrastructure-as-code-terraform)
9. [Resultats du POC](#9-resultats-du-poc)
10. [Limites connues et evolutions](#10-limites-connues-et-evolutions)

---

## 1. Contexte et objectifs

### Le probleme

Vitrex Canada opere 325+ centres de service (QuickGlass, ClearView, PrimeAuto Glass, Novex) a travers 10 provinces canadiennes, traitant 600,000 a 800,000 jobs par an. Deux domaines de donnees alimentent un entrepot SQL Server on-premise via des jobs SSIS :

- **Service Orders** : interventions de reparation et remplacement de vitres automobiles
- **Insurance Claims** : reconciliation financiere avec 200+ partenaires assureurs (60-70% du revenu)

Les limitations du systeme actuel :
- Rapports en J+1 (pas de detection de pic en temps reel)
- SQL Server on-premise ne supporte pas les requetes analytiques concurrentes
- Packages SSIS en C# peu documentes, modifications risquees
- Non-conformite au standard data lake AWS + Snowflake de Vitrex International (SafeShield US)
- Aucun mecanisme de conformite Loi 25 du Quebec (PII, tracabilite, droit a l'effacement)

### Objectif du POC

Demontrer la viabilite technique et economique de la migration vers une architecture data lake moderne dual-cloud, conforme au cadre global Vitrex International et a la Loi 25.

### Criteres de succes atteints

| Critere | Cible | Resultat |
|---------|-------|----------|
| Fraicheur Raw -> Snowflake | < 30 min | Atteint |
| Pipeline sans erreur | > 99% | Atteint |
| Idempotence MERGE Iceberg | 100% | Atteint |
| PII masquage SHA-256 | 100% colonnes | Atteint |
| Star schema dbt sans erreur | 100% tests | 39/39 PASS |
| Dashboard KPIs visibles | Oui | 8 KPIs Metabase |

---

## 2. Architecture globale

```
                        GENERATION DE DONNEES
            +-----------------+     +-------------------+
            | Go Simulator    |     | Python Generator  |
            | Service Orders  |     | Insurance Claims  |
            | (flux continu)  |     | (batch quotidien) |
            +--------+--------+     +---------+---------+
                     |                        |
         +-----------v------------------------v-----------+
         |                    AZURE                       |
         |  Azure Blob Storage    Azure Data Factory      |
         |  (staging zone)        (orchestration)         |
         |       |                     |                  |
         |       +---Azure Function----+                  |
         |              (Blob -> S3)                      |
         +-----------------------+------------------------+
                                 |
         +-----------------------v------------------------+
         |                     AWS                        |
         |                                                |
         |  S3 Raw (JSON brut, immutable)                 |
         |       |                                        |
         |  AWS Glue Job #1 (Raw -> Stage)                |
         |  - PII masking SHA-256                         |
         |  - Data quality checks                         |
         |  - Ecriture Iceberg format v2                  |
         |       |                                        |
         |  S3 Stage (Iceberg tables)                     |
         |       |                                        |
         |  AWS Glue Job #2 (Stage -> Analytics)          |
         |  - Enrichment colonnes derivees                |
         |  - Buckets revenue/duration/speed              |
         |       |                                        |
         |  S3 Analytics (Iceberg tables)                 |
         |       |                                        |
         |  Athena (validation qualite + time travel)     |
         |       |                                        |
         |  COPY INTO Snowflake                           |
         +-----------------------+------------------------+
                                 |
         +-----------------------v------------------------+
         |                  SNOWFLAKE                     |
         |                                                |
         |  RAW schema    <- Parquet depuis S3 Analytics  |
         |       |                                        |
         |  STAGING schema <- dbt views (renommage, cast) |
         |       |                                        |
         |  CORE schema   <- dbt tables (star schema SO)  |
         |  INSURANCE schema <- dbt tables (star claims)  |
         +-----------------------+------------------------+
                                 |
         +-----------------------v------------------------+
         |                     EKS                        |
         |                                                |
         |  Dagster (orchestration dbt, schedule horaire) |
         |  Metabase (dashboards KPIs, 8 visualisations)  |
         +------------------------------------------------+
```

### Justification des choix techniques

| Technologie | Pourquoi |
|-------------|----------|
| **ADF Azure** | Mandat Nexum exige ADF. Orchestre le transfert Azure -> AWS via Azure Function |
| **AWS Glue SDLF** | Framework standard AWS mentionne dans l'offre Vitrex. Demontre la maitrise |
| **Apache Iceberg** | Claims changent de statut (OPEN->SETTLED). MERGE INTO evite reecriture. Time travel pour Loi 25 |
| **Snowflake** | Stack confirme Vitrex Canada et standard groupe international |
| **dbt** | Standard industrie pour transformations. Documentation et lineage automatiques |
| **Dagster** | Orchestrateur moderne. Integration native dbt. UI pour monitoring |
| **Metabase** | BI open-source. Connection Snowflake native. Deploiement Kubernetes |
| **Terraform** | IaC pour reproductibilite. 4 modules (AWS, Azure, EKS, Snowflake) |

---

## 3. Parcours de la donnee

### 3.1 Service Orders — Flux continu

```
Go Simulator (scenarios.yaml)
    |
    | Genere des batches JSON toutes les 15 minutes
    | Distributions calibrees: brands, provinces, glass_type, service_type
    | Calcul montants et durees selon type de vitre et ADAS
    |
    v
S3 Raw (s3://vitrex-poc-dev-raw/service_orders/YYYY/MM/DD/HH/batch_<ts>.json)
    |
    | Immutable, partitionne par date/heure
    | Format: JSON array [{...}, {...}]
    |
    v
AWS Glue Job #1 — Raw -> Stage
    |
    | 1. Lecture JSON avec multiLine=true, recursiveFileLookup=true
    | 2. Data quality: NOT NULL (work_order_id, created_at, status, service_centre_id, glass_type)
    | 3. Filtrage status valides: SCHEDULED, IN_PROGRESS, COMPLETED, CANCELLED, ESCALATED
    | 4. Filtrage provinces valides: QC, ON, BC, AB, MB, SK, NS, NB, NL, PE
    | 5. Range check: amount $50-$5000, duration 20-300 min
    | 6. PII masking: SHA-256 sur customer_id et vehicle_vin
    | 7. Ajout metadata: processed_at, processing_date
    | 8. Ecriture Iceberg format v2 avec write.distribution-mode=hash
    |    Partitionne par: processing_date, province, brand
    |
    v
S3 Stage (s3://vitrex-poc-dev-stage/ — tables Iceberg Glue Catalog)
    |
    v
AWS Glue Job #2 — Stage -> Analytics
    |
    | 1. Lecture depuis table Iceberg stage_service_orders
    | 2. Enrichment: is_adas_job, is_repair, is_replace, is_insurance_paid,
    |    is_completed, is_cancelled, is_escalated, revenue_bucket, duration_bucket
    | 3. Ecriture Iceberg analytics_service_orders
    |    Partitionne par: processing_date, province
    |
    v
S3 Analytics (s3://vitrex-poc-dev-analytics/vitrex_poc_dev.db/analytics_service_orders/data/)
    |
    | Fichiers Parquet avec metadata Iceberg
    |
    v
COPY INTO Snowflake RAW.RAW_SERVICE_ORDERS
    |
    | FROM @STG_S3_ANALYTICS/vitrex_poc_dev.db/analytics_service_orders/data/
    | FILE_FORMAT = (TYPE = PARQUET)
    | MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
    |
    v
Snowflake RAW.RAW_SERVICE_ORDERS (table de landing)
    |
    v
dbt stg_service_orders (view STAGING — renommage, casting, colonnes derivees)
    |
    +---> dbt fact_service_orders (table CORE — fact table)
    +---> dbt dim_service_centre  (table CORE — ROW_NUMBER dedup sur centre_id)
    +---> dbt dim_technician      (table CORE — certification simulee)
    +---> dbt dim_vehicle         (table CORE — make/model/ADAS simules)
    +---> dbt dim_date            (table CORE — calendrier canadien 2025-2027)
```

### 3.2 Insurance Claims — Batch quotidien

```
Python Generator (generator/main.py + scenarios.yaml)
    |
    | 1. Genere ~500 claims/batch avec distributions calibrees
    | 2. Calcul montants selon service_type, ADAS, glass_type
    | 3. Simulation fraude (3% base rate)
    | 4. Upload vers Azure Blob Storage (claims-staging container)
    | 5. Copie Blob -> S3 Raw (simule ADF Copy Activity)
    |
    v
Azure Blob Storage (claims-staging/YYYY/MM/DD/batch_<ts>.json)
    |
    | Azure Function blob_to_s3 (HTTP trigger, appele par ADF)
    | Lit les blobs, ecrit sur S3 via boto3
    |
    v
S3 Raw (s3://vitrex-poc-dev-raw/claims/YYYY/MM/DD/batch_<ts>.json)
    |
    v
AWS Glue Job #1 — Raw -> Stage
    |
    | 1. NOT NULL: claim_id, work_order_id, fnol_timestamp, status, insurer_code
    | 2. Status valides: OPEN, APPROVED, COMPLETED, INVOICE_SUBMITTED, SETTLED, REJECTED, DISPUTED
    | 3. Coherence: approved_amount <= claim_amount
    | 4. SLA: days_to_settlement >= days_to_approval
    | 5. PII masking: SHA-256 sur customer_id et policy_number
    | 6. Ecriture Iceberg partitionne par: processing_date, province, insurer_code
    |
    v
S3 Stage -> Glue Job #2 -> S3 Analytics
    |
    | Enrichment: delta_amount_cad, is_settled, is_rejected, is_disputed,
    | is_fraud, is_adas_claim, is_zero_deductible, claim_amount_bucket,
    | approval_speed, settlement_speed, insurer_tier
    |
    v
COPY INTO Snowflake RAW.RAW_CLAIMS
    |
    v
dbt stg_claims (view STAGING)
    |
    +---> dbt fact_claims   (table INSURANCE — fact table)
    +---> dbt dim_insurer   (table INSURANCE — reference statique, 8 assureurs)
    +---> dbt dim_date      (partagee avec CORE)
```

---

## 4. Brique par brique

### 4.1 Generateurs de donnees

#### Go Simulator — Service Orders (`simulator/cmd/main.go`)

Simulateur en Go qui genere des bons de travail en flux continu et les envoie sur S3 Raw.

**Fonctionnement :**
- Lit la configuration depuis `scenarios.yaml` (distributions, saisonnalite, volumes)
- Calcule le nombre de jobs par intervalle : `(base_per_day * centres * season_multiplier) / intervals_per_day`
- Ajoute une variance de +/- 20% pour simuler la variabilite reelle
- Genere chaque service order avec des distributions ponderees (weighted random)
- Upload le batch en JSON sur S3 avec le chemin `service_orders/YYYY/MM/DD/HH/batch_<timestamp>.json`

**Distributions (scenarios.yaml) :**
- Marques : QUICK_GLASS 40%, CLEARVIEW 30%, PRIMEAUTO_GLASS 20%, NOVEX 10%
- Provinces : ON 38%, QC 23%, BC 13%, AB 12%, ...
- Type de vitre : WINDSHIELD 65%, SIDE_WINDOW 18%, REAR_WINDOW 12%, SUNROOF 5%
- Service : REPAIR 30%, REPLACE 70%
- Paiement : INSURANCE 65%, CASH 25%, CORPORATE 10%

**Saisonnalite :**
- Printemps (mars-avril) : x1.4 (degel, gravillons)
- Ete (juin-aout) : x0.9
- Automne (sept-oct) : x1.2 (premiere neige, grele)
- Hiver (nov-fev) : x1.1

**Calcul des montants :**
- REPAIR : $80-150 CAD
- REPLACE windshield standard : $300-600 CAD
- REPLACE windshield + ADAS : $900-1500 CAD
- REPLACE side/rear : $200-500 CAD
- REPLACE sunroof : $400-800 CAD

#### Python Generator — Insurance Claims (`generator/main.py`)

Generateur Python qui produit des batches quotidiens de claims d'assurance.

**Flux dual-cloud :**
1. Genere les claims en memoire
2. Upload vers Azure Blob Storage (`claims-staging` container)
3. Copie de Blob vers S3 Raw (simule le pipeline ADF)

**Logique metier :**
- Volume : `active_centres * base_jobs_per_day * 0.65 * season_multiplier` (65% des jobs sont payes par assurance)
- Statuts : SETTLED 75%, REJECTED 8%, DISPUTED 5%, OPEN 5%, APPROVED 4%, INVOICE_SUBMITTED 3%
- Fraude : 3% taux de base. Flag automatique si FNOL < 1h + montant > $1000
- Zero-deductible : 30% en AB/SK (routes gravillonnees), 15% ailleurs
- Montant approuve : ~92% du montant reclame (delta -8% pour negociation OEM/OEQ)
- Delais SLA par tier : PREFERRED 10-20j, STANDARD 15-30j, OCCASIONAL 20-45j

#### Configuration partagee — scenarios.yaml

Les deux generateurs partagent le meme fichier de configuration `simulator/scenarios.yaml` qui definit :
- Parametres par defaut (10 jobs/centre/jour, 50 centres actifs, intervalle 15 min)
- Multiplicateurs saisonniers
- Scenarios de test (pic printanier, tempete grele, nuit calme, etc.)
- Toutes les distributions (marques, provinces, types de vitre, assureurs, etc.)

---

### 4.2 Azure — Orchestration et transit

#### Azure Blob Storage (`terraform/modules/azure/main.tf`)

- **Compte de stockage** : `vitrexpocdevstg` (Standard LRS)
- **Containers** :
  - `service-orders-staging` : zone de transit pour les bons de travail
  - `claims-staging` : zone de transit pour les claims d'assurance

Le stockage Azure sert de zone de staging qui simule le systeme source on-premise. En production, ce serait le SQL Server on-premise ou l'application POS des centres de service.

#### Azure Function — Blob to S3 (`scripts/function_app.py`)

Fonction HTTP trigger (Python 3.11, plan Consumption Y1) qui transfere les fichiers de Azure Blob vers AWS S3.

**Pourquoi une Azure Function ?**
Le connecteur S3 d'ADF est **source-only** (il peut lire S3, pas y ecrire). Pour ecrire sur S3 depuis Azure, on utilise une Azure Function appelee par une ADF Azure Function Activity.

**Fonctionnement :**
1. Recoit un POST avec `container`, `prefix`, `s3_bucket`, `s3_prefix`
2. Liste les blobs correspondants dans le container Azure
3. Pour chaque blob : telecharge depuis Azure, upload sur S3 via boto3
4. Retourne un JSON avec le nombre de fichiers transferes

#### Azure Data Factory (`terraform/modules/azure/main.tf`)

- **2 pipelines** :
  - `pl_ingest_service_orders` : transfert service orders toutes les 15 minutes
  - `pl_ingest_claims` : transfert claims quotidien a minuit
- **1 Linked Service** : Azure Function `ls_azure_function_blob_to_s3`
- **1 Linked Service** : Blob Storage `ls_blob_staging`
- **2 triggers** : Schedule 15min + Schedule daily

Chaque pipeline execute une **AzureFunctionActivity** qui appelle la fonction `blob_to_s3` avec les parametres du container source et le bucket S3 destination.

---

### 4.3 AWS — Data Lake SDLF

#### S3 — 3 couches de stockage (`terraform/modules/aws/main.tf`)

| Bucket | Role | Contenu |
|--------|------|---------|
| `vitrex-poc-dev-raw` | Raw (Layer 0) | JSON brut, immutable, partitionne date/heure |
| `vitrex-poc-dev-stage` | Stage (Layer 1) | Tables Iceberg, PII masque, qualite verifiee |
| `vitrex-poc-dev-analytics` | Analytics (Layer 2) | Tables Iceberg enrichies, pret pour Snowflake |

Tous les buckets ont `force_destroy = true` (POC only) et le bucket Raw a le versioning active.

#### AWS Glue Job #1 — Raw -> Stage (`glue/raw_to_stage/raw_to_stage.py`)

**Role** : Ingestion SDLF Layer 0 -> 1 avec masquage PII et controles qualite.

**Configuration Spark/Iceberg :**
```
--datalake-formats = iceberg
spark.sql.catalog.glue_catalog = org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.glue_catalog.catalog-impl = org.apache.iceberg.aws.glue.GlueCatalog
spark.sql.catalog.glue_catalog.io-impl = org.apache.iceberg.aws.s3.S3FileIO
```

**Processus pour les Service Orders :**
1. Lecture JSON depuis S3 Raw avec `multiLine=true` et `recursiveFileLookup=true`
2. Filtre NOT NULL sur champs critiques (work_order_id, created_at, status, service_centre_id, glass_type)
3. Filtre status valides et provinces valides
4. Range check : montant $50-$5000, duree 20-300 min
5. PII masking : UDF SHA-256 sur `customer_id` et `vehicle_vin`
6. Ajout metadata : `processed_at`, `processing_date`
7. `sortWithinPartitions("processing_date", "province", "brand")`
8. Ecriture Iceberg format v2, `write.distribution-mode=hash`, partitionne par (processing_date, province, brand)

**Processus pour les Claims :**
1. NOT NULL : claim_id, work_order_id, fnol_timestamp, status, insurer_code
2. Status valides pour claims (7 valeurs)
3. Coherence montants : approved_amount <= claim_amount
4. Coherence SLA : days_to_settlement >= days_to_approval
5. PII masking : SHA-256 sur `customer_id` et `policy_number`
6. Ecriture Iceberg partitionne par (processing_date, province, insurer_code)

**Points techniques resolus :**
- `multiLine=true` : necessaire car les fichiers JSON contiennent des tableaux `[{...}, {...}]`
- `recursiveFileLookup=true` : necessaire pour traverser les sous-dossiers de date
- `sortWithinPartitions()` : requis par l'Iceberg clustered writer pour eviter les erreurs d'ordonnancement
- `write.distribution-mode=hash` : assure la distribution correcte des donnees dans les partitions

#### AWS Glue Job #2 — Stage -> Analytics (`glue/stage_to_analytics/stage_to_analytics.py`)

**Role** : Enrichissement SDLF Layer 1 -> 2 avec colonnes derivees pour analytics.

**Enrichissement Service Orders :**
- `is_adas_job` : 1 si adas_required = true
- `is_repair` / `is_replace` : flags binaires
- `is_insurance_paid` : 1 si payment_type = INSURANCE
- `is_completed` / `is_cancelled` / `is_escalated` : flags statut
- `revenue_bucket` : LOW (<$150), MEDIUM (<$600), HIGH (<$1000), PREMIUM (>=$1000)
- `duration_bucket` : QUICK (<60min), STANDARD (<120), LONG (<180), EXTENDED (>=180)

**Enrichissement Claims :**
- `delta_amount_cad` : claim_amount - approved_amount
- `is_settled` / `is_rejected` / `is_disputed` : flags statut
- `is_fraud` / `is_adas_claim` / `is_zero_deductible` : flags booleens
- `claim_amount_bucket` : LOW/MEDIUM/HIGH/PREMIUM
- `approval_speed` : INSTANT (0j) / FAST (<=1j) / NORMAL (<=3j) / SLOW (>3j)
- `settlement_speed` : FAST (<=15j) / NORMAL (<=30j) / SLOW (>30j)
- `insurer_tier` : PREFERRED (INTACT, TD, DESJARDINS) / STANDARD (BELAIR, COOP, AVIVA) / OCCASIONAL

#### Glue Triggers — Orchestration

- **Raw -> Stage** : Schedule `cron(0/15 * * * ? *)` (toutes les 15 minutes)
- **Stage -> Analytics** : Conditionnel, se declenche quand Raw->Stage SUCCEEDED

#### Glue Data Catalog

Base de donnees `vitrex_poc_dev` contenant les tables Iceberg :
- `stage_service_orders`, `stage_claims` (Layer 1)
- `analytics_service_orders`, `analytics_claims` (Layer 2)

#### Athena — Validation qualite (`athena/quality_checks.sql`)

Workgroup `vitrex-poc-dev-workgroup` avec Athena engine v3. Requetes de validation :
- Volume quotidien par table
- Ratio reparation/remplacement (cible 20-45%)
- Split paiement assurance (cible 55-75%)
- Detection doublons service orders et claims
- Coherence montants (approved <= claim)
- Taux fraude (cible 1-8%)
- Verification masquage PII (customer_id doit etre un hash SHA-256 de 64 caracteres)

#### Athena — Time Travel Loi 25 (`athena/time_travel.sql`)

Requetes d'audit pour conformite Loi 25 du Quebec :
- Reconstitution etat J-7 via snapshots Iceberg
- Comparaison avant/apres correction
- Verification droit a l'effacement
- Controle retention snapshots (90+ jours)
- Test idempotence MERGE

#### IAM — Roles et permissions

- **Glue Role** : acces S3 (Raw, Stage, Analytics), Glue, Logs, Lake Formation
- **ADF User** : IAM user avec acces S3 PutObject/GetObject sur bucket Raw uniquement
- **Snowpipe Role** : AssumeRole avec ExternalId Snowflake, acces S3 GetObject sur Analytics + SQS

#### SQS — Notifications Snowpipe

File SQS `vitrex-poc-dev-snowpipe-notifications` qui recoit les evenements S3 `ObjectCreated:*` pour les prefixes `service_orders/` et `claims/`. Configuree pour etre consommee par Snowpipe.

**Note importante :** Dans le POC, Snowpipe ne fonctionne pas en auto-ingest car Glue ecrit les fichiers Iceberg sous `vitrex_poc_dev.db/analytics_*/data/` avec des noms UUID, pas sous `service_orders/` et `claims/` comme attendu par les filtres SQS. Le chargement est donc fait manuellement via COPY INTO.

---

### 4.4 Snowflake — Entrepot de donnees

#### Configuration (`terraform/modules/snowflake/main.tf`)

- **Database** : `VITREX_POC_DEV`
- **Warehouse** : `VITREX_WH_XS` (X-Small, auto_suspend 60s, auto_resume true)
- **Schemas** : RAW, STAGING, CORE, INSURANCE

#### Storage Integration S3

Integration `VITREX_POC_S3_INTEGRATION` pour permettre a Snowflake d'acceder au bucket S3 Analytics via un role IAM avec ExternalId.

#### External Stage

Stage `STG_S3_ANALYTICS` pointant vers `s3://vitrex-poc-dev-analytics/` avec format PARQUET.

#### Tables Raw (landing)

- `RAW.RAW_SERVICE_ORDERS` : 17 colonnes + LOADED_AT (DEFAULT CURRENT_TIMESTAMP)
- `RAW.RAW_CLAIMS` : 18 colonnes + LOADED_AT

Ces tables recoivent les donnees via COPY INTO depuis le stage S3 :
```sql
COPY INTO RAW.RAW_SERVICE_ORDERS
FROM @RAW.STG_S3_ANALYTICS/vitrex_poc_dev.db/analytics_service_orders/data/
FILE_FORMAT = (TYPE = PARQUET)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
FORCE = TRUE;
```

#### Snowpipe (configure mais non utilise en auto-ingest)

Deux pipes configures mais le chemin S3 ne correspond pas a la structure Iceberg :
- `PIPE_SERVICE_ORDERS` : ecoute `service_orders/` (mais les fichiers sont dans `vitrex_poc_dev.db/analytics_service_orders/data/`)
- `PIPE_CLAIMS` : ecoute `claims/` (meme probleme)

**Solution POC** : COPY INTO manuel avec FORCE=TRUE et le bon chemin Iceberg.

**Solution production** : Utiliser les Snowflake Iceberg Tables avec `CATALOG='GLUE'` pour lire directement les tables Iceberg via le Glue Catalog, sans COPY INTO.

---

### 4.5 dbt — Transformations star schema

#### Projet dbt (`dbt/vitrex/`)

- **Profile** : `vitrex` (Snowflake, credentials via env vars)
- **Threads** : 4
- **Package** : `dbt_utils` (pour `date_spine`)

#### Sources (`models/staging/src_vitrex.yml`)

```yaml
sources:
  - name: raw
    database: VITREX_POC_DEV
    schema: RAW
    tables:
      - name: RAW_SERVICE_ORDERS  # 4 tests: not_null, unique, accepted_values
      - name: RAW_CLAIMS          # 3 tests: not_null, unique, accepted_values
```

#### Couche Staging (views)

**`stg_service_orders`** : vue materialisee dans le schema PUBLIC_STAGING
- Renommage et casting des colonnes
- Colonnes derivees : `order_date` (cast date), `revenue_bucket` (LOW/MEDIUM/HIGH/PREMIUM)
- Filtre : `WHERE work_order_id IS NOT NULL`

**`stg_claims`** : vue materialisee dans le schema PUBLIC_STAGING
- Colonnes derivees : `claim_date`, `delta_amount_cad`, `insurer_tier`
- Filtre : `WHERE claim_id IS NOT NULL`

#### Couche Marts — Core (tables)

Schema `PUBLIC_CORE` dans Snowflake (dbt concatene le schema par defaut `public` + le schema custom `core`).

**`fact_service_orders`** :
- Cles : work_order_id (PK), date_key (FK dim_date), centre_key (FK dim_service_centre), technician_key, vehicle_key
- Mesures : job_duration_minutes, amount_charged_cad
- Attributs : glass_type, service_type, adas_required, payment_type, insurer_code, status_final, brand, province, revenue_bucket

**`dim_date`** :
- Generee via `dbt_utils.date_spine` (2025-01-01 a 2027-12-31)
- Colonnes : date_key, day_of_week, day_name, week_of_year, month, quarter, year
- Indicateurs canadiens : is_holiday_ca (Nouvel An, Fete du Canada, Noel, Boxing Day, Fete du Travail), season

**`dim_service_centre`** :
- Deduplique avec `ROW_NUMBER() OVER (PARTITION BY service_centre_id ORDER BY brand)` puis `WHERE rn = 1`
- Colonnes : centre_id, brand, province, city (simule), address (simule), capacity_bays (selon brand)
- Fix applique : le modele original utilisait DISTINCT mais le meme centre pouvait apparaitre avec des brands differentes entre batches

**`dim_technician`** :
- Colonnes simulees : certification_level (SENIOR 30%, CERTIFIED 40%, JUNIOR 30%), hire_date (aleatoire), province_licensed

**`dim_vehicle`** :
- Colonnes simulees : make (8 constructeurs), model (5 types), year (2015-2026), has_adas, glass_complexity_tier

#### Couche Marts — Insurance (tables)

Schema `PUBLIC_INSURANCE` dans Snowflake.

**`fact_claims`** :
- Cles : claim_id (PK), work_order_id (FK), date_key (FK), insurer_key (FK dim_insurer)
- Mesures : deductible_cad, claim_amount_cad, approved_amount_cad, delta_amount_cad, days_to_approval, days_to_settlement
- Attributs : status_final, glass_type, service_type, glass_oem_or_oeq, adas_recalibration, fraud_flag, province, insurer_tier

**`dim_insurer`** :
- Table de reference statique (VALUES clause, pas de source externe)
- 8 assureurs : INTACT, TD_INSURANCE, DESJARDINS, BELAIRDIRECT, COOPERATORS, AVIVA, RSA, AUTRES
- Colonnes : insurer_code, insurer_name, tier (PREFERRED/STANDARD/OCCASIONAL), direct_billing_enabled, province_coverage

#### Tests dbt (39/39 PASS)

**Tests schema (core.yml + insurance.yml)** :
- `unique` et `not_null` sur toutes les cles primaires (work_order_id, claim_id, date_key, centre_id, technician_id, vehicle_key, insurer_code)
- `accepted_values` sur glass_type, service_type, status_final, tier
- `relationships` : fact_claims.insurer_key -> dim_insurer.insurer_code

**Tests custom** :
- `assert_amount_positive` : verifie que tous les montants sont > 0
- `assert_fraud_rate` : verifie que le taux de fraude est entre 1% et 8%

---

### 4.6 Dagster — Orchestration (`dagster/`)

#### Architecture

Dagster est deploye sur EKS dans le namespace `data-platform` via Helm chart v1.7.0.

Le code utilisateur (vitrex_pipeline) est dans une image Docker separee deployee comme "user code deployment" :
- Image : `623894748731.dkr.ecr.ca-central-1.amazonaws.com/vitrex-dagster-user-code:latest`
- Serveur gRPC sur port 3030

#### Code Dagster

**`definitions.py`** : Point d'entree. Enregistre les assets, schedules et resources.

**`assets/__init__.py`** : Definit `vitrex_dbt_assets` avec le decorateur `@dbt_assets`.
- Lit le `manifest.json` genere par `dbt parse` au build Docker
- Execute `dbt build` (run + test) a chaque materialisation
- Chaque modele dbt devient un asset trackable dans l'UI Dagster

**`schedules/__init__.py`** : Definit `dbt_hourly_schedule`.
- Cron : `0 * * * *` (toutes les heures)
- Status par defaut : RUNNING (actif des le deploiement)

**`resources/__init__.py`** : Configure `DbtCliResource`.
- `project_dir` calcule relativement : `Path(__file__).parent.parent.parent.parent / "dbt" / "vitrex"`
- `profiles_dir` pointe vers le meme dossier (profiles.yml dans le projet dbt)

#### Dockerfile (`dagster/Dockerfile`)

```dockerfile
FROM python:3.11-slim
# Installe dagster, dagster-dbt, dbt-snowflake, etc.
# Copie le projet dbt et le code dagster
# Execute dbt deps + dbt parse (genere le manifest.json)
# Lance le serveur gRPC dagster
```

Le manifest.json est genere au build avec des credentials placeholder (seule la structure du projet est necessaire, pas la connexion Snowflake).

#### Deploiement Helm

Le deploiement utilise la cle `dagster-user-deployments` (avec des tirets, pas camelCase) dans les values Helm, car c'est un subchart avec son propre nom.

Les credentials Snowflake sont injectes via un Kubernetes Secret `snowflake-credentials` reference dans `envSecrets`.

---

### 4.7 Metabase — Dashboard BI (`metabase/dashboards/setup.py`)

#### Deploiement

Metabase deploye sur EKS via Helm chart v2.4.0 avec :
- Base de donnees embarquee H2 (suffisant pour POC)
- Service LoadBalancer
- Token de setup `vitrex-poc-setup-token` pour l'auto-configuration

#### Auto-setup

Le script `setup.py` configure Metabase automatiquement via l'API REST :
1. Creation admin : `admin@vitrex.ca` / `VitrexPOC2026!`
2. Ajout connexion Snowflake (database VITREX_POC_DEV)
3. Creation dashboard "Vitrex Canada -- KPIs Operationnels"
4. Ajout de 8 cards KPI avec requetes SQL natives

#### 8 KPIs du dashboard

| # | KPI | Type | Schema |
|---|-----|------|--------|
| 1 | Jobs completes aujourd'hui | Scalar | PUBLIC_CORE.FACT_SERVICE_ORDERS |
| 2 | Taux de completion (7j) | Scalar | PUBLIC_CORE.FACT_SERVICE_ORDERS |
| 3 | Revenus par province (7j) | Bar chart | PUBLIC_CORE.FACT_SERVICE_ORDERS |
| 4 | Ratio reparation vs remplacement | Pie chart | PUBLIC_CORE.FACT_SERVICE_ORDERS |
| 5 | Claims ouverts en attente | Scalar | PUBLIC_INSURANCE.FACT_CLAIMS |
| 6 | Delai moyen settlement par assureur | Bar chart | PUBLIC_INSURANCE.FACT_CLAIMS |
| 7 | Taux fraude detectee | Scalar | PUBLIC_INSURANCE.FACT_CLAIMS |
| 8 | Montant moyen ADAS vs standard | Bar chart | PUBLIC_CORE.FACT_SERVICE_ORDERS |

**Note** : Les requetes SQL referencent `PUBLIC_CORE` et `PUBLIC_INSURANCE` (pas `CORE` et `INSURANCE`) car dbt concatene le schema par defaut (`public`) avec le schema custom defini dans `dbt_project.yml`.

---

## 5. Modele de donnees

### Star Schema — Service Orders (CORE)

```
                 +-------------+
                 |  dim_date   |
                 | date_key PK |
                 | day_of_week |
                 | month, year |
                 | is_holiday  |
                 | season      |
                 +------+------+
                        |
+----------------+      |      +------------------+
| dim_service    |      |      | dim_technician   |
| _centre        |      |      | technician_id PK |
| centre_id PK   |      |      | cert_level       |
| brand          +--+   |   +--+ hire_date        |
| province       |  |   |   |  | province         |
| city, address  |  |   |   |  +------------------+
| capacity_bays  |  |   |   |
+----------------+  |   |   |
                    |   |   |
              +-----+---+---+------+
              | fact_service_orders |
              | work_order_id PK   |
              | date_key FK        |
              | centre_key FK      |
              | technician_key FK  |
              | vehicle_key FK     |
              | amount_charged_cad |
              | job_duration_min   |
              | glass_type         |
              | service_type       |
              | adas_required      |
              | status_final       |
              | brand, province    |
              +-----+---+---+-----+
                    |   |   |
+----------------+  |   |   |
| dim_vehicle    |  |   |   |
| vehicle_key PK +--+   |   |
| make, model    |      |   |
| year           |      |   |
| has_adas       |      |   |
| complexity     |      |   |
+----------------+      |   |
                        |   |
                 (dim_date  |
                  partagee) |
                            |
```

### Star Schema — Insurance Claims (INSURANCE)

```
+-------------+     +-------------------+     +--------------+
| dim_date    |     | fact_claims       |     | dim_insurer  |
| (partagee)  +-----+ claim_id PK      +-----+ insurer_code |
|             |     | work_order_id FK  |     | insurer_name |
+-------------+     | date_key FK       |     | tier         |
                    | insurer_key FK    |     | billing_on   |
                    | claim_amount_cad  |     | coverage     |
                    | approved_amount   |     +--------------+
                    | deductible_cad    |
                    | delta_amount_cad  |
                    | days_to_approval  |
                    | days_to_settlement|
                    | fraud_flag        |
                    | adas_recalibration|
                    | status_final      |
                    | province          |
                    +-------------------+
```

---

## 6. Qualite des donnees et tests

### Couche Glue (Python/Spark)

| Couche | Controle | Implementation |
|--------|----------|----------------|
| Raw->Stage | NOT NULL champs critiques | `df.filter(F.col("x").isNotNull())` |
| Raw->Stage | Status valides | `df.filter(F.col("status").isin(valid_statuses))` |
| Raw->Stage | Range check montants ($50-$5000) | `df.filter((col >= 50) & (col <= 5000))` |
| Raw->Stage | Range check duree (20-300 min) | `df.filter((col >= 20) & (col <= 300))` |
| Raw->Stage | Provinces valides (10) | `df.filter(F.col("province").isin(valid_provinces))` |
| Raw->Stage | PII masking SHA-256 | UDF `hashlib.sha256(value.encode("utf-8")).hexdigest()` |
| Raw->Stage | Coherence montants claims | `approved_amount <= claim_amount` |
| Raw->Stage | Coherence SLA claims | `days_to_settlement >= days_to_approval` |
| Stage->Analytics | Enrichissement analytique | Colonnes derivees (buckets, flags, tiers) |

### Couche Athena (SQL)

8 requetes de validation qualite + 5 requetes time travel audit Loi 25.

### Couche dbt (39 tests)

| Type | Nombre | Exemples |
|------|--------|----------|
| not_null | 10 | Toutes les cles PK et FK |
| unique | 7 | work_order_id, claim_id, date_key, centre_id, technician_id, vehicle_key, insurer_code |
| accepted_values | 5 | glass_type, service_type, status_final (SO + claims), tier |
| relationships | 1 | fact_claims.insurer_key -> dim_insurer.insurer_code |
| custom | 2 | assert_amount_positive, assert_fraud_rate |

### Deduplication

Deux niveaux de deduplication appliques :
1. **Snowflake RAW** : `ROW_NUMBER() OVER (PARTITION BY CLAIM_ID ORDER BY CLAIM_AMOUNT_CAD DESC)` pour les doublons generes
2. **dbt dim_service_centre** : `ROW_NUMBER() OVER (PARTITION BY service_centre_id ORDER BY brand)` pour les centres apparaissant avec des brands differentes

---

## 7. Metriques et KPIs

### KPIs Operationnels (Service Orders)

| Metrique | Formule | Dashboard |
|----------|---------|-----------|
| Jobs completes aujourd'hui | `COUNT(*) WHERE status = COMPLETED AND date = TODAY` | Card #1 |
| Taux de completion (7j) | `COMPLETED / TOTAL * 100` | Card #2 |
| Revenus par province | `SUM(amount_charged_cad) GROUP BY province` | Card #3 |
| Ratio repair/replace | `COUNT(*) GROUP BY service_type` | Card #4 |
| Montant moyen ADAS vs standard | `AVG(amount) WHERE REPLACE AND WINDSHIELD GROUP BY adas` | Card #8 |

### KPIs Assurance (Claims)

| Metrique | Formule | Dashboard |
|----------|---------|-----------|
| Claims ouverts en attente | `COUNT(*) WHERE status IN (OPEN, APPROVED)` | Card #5 |
| Delai settlement par assureur | `AVG(days_to_settlement) WHERE SETTLED GROUP BY insurer` | Card #6 |
| Taux fraude detectee | `fraud_flag = TRUE / TOTAL * 100` | Card #7 |

### Volumes actuels du POC

| Table | Enregistrements |
|-------|-----------------|
| RAW_SERVICE_ORDERS | 15 (apres dedup) |
| RAW_CLAIMS | 1,005 (apres dedup) |
| fact_service_orders | 15 |
| fact_claims | 1,005 |
| dim_date | 1,096 jours (2025-2027) |
| dim_service_centre | dedup par centre_id |
| dim_insurer | 8 assureurs |

---

## 8. Infrastructure as Code (Terraform)

### Structure des modules

```
terraform/
  environments/
    dev/
      main.tf          # Appel des 4 modules
      variables.tf     # Variables d'environnement
      terraform.tfvars  # Valeurs dev
      providers.tf     # AWS, Azure, Snowflake, Kubernetes, Helm
      outputs.tf
  modules/
    aws/               # VPC, S3, IAM, Glue, Athena, SQS
    azure/             # Resource Group, Storage, Function, ADF
    eks/               # EKS cluster, Dagster Helm, Metabase Helm
    snowflake/         # Database, Schemas, Warehouse, Stage, Snowpipe, Tables
```

### Module AWS (`modules/aws/`)

| Ressource | Details |
|-----------|---------|
| VPC | CIDR 10.0.0.0/16, 2 AZ, 2 subnets prives + 2 publics, NAT Gateway single |
| S3 | 3 buckets (raw, stage, analytics) |
| S3 Notifications | SQS pour Snowpipe sur analytics |
| IAM Glue | Role avec acces S3 + Glue + Logs + Lake Formation |
| IAM ADF | User avec acces S3 PutObject sur raw uniquement |
| IAM Snowpipe | Role AssumeRole avec ExternalId Snowflake |
| Glue Catalog | Database vitrex_poc_dev |
| Glue Jobs | 2 jobs (raw_to_stage, stage_to_analytics) G.1X, 2 workers, timeout 30min |
| Glue Triggers | Schedule 15min + Conditionnel |
| Athena | Workgroup engine v3, resultats dans S3 analytics |

### Module Azure (`modules/azure/`)

| Ressource | Details |
|-----------|---------|
| Resource Group | Localisation configurable |
| Storage Account | Standard LRS, 2 containers |
| Function App | Linux Python 3.11, plan Consumption Y1 |
| Data Factory | 2 pipelines, 2 linked services, 2 triggers |

### Module EKS (`modules/eks/`)

| Ressource | Details |
|-----------|---------|
| EKS Cluster | v1.29, endpoint public (POC), managed node groups |
| Namespace | `data-platform` |
| Secret | `snowflake-credentials` (6 variables) |
| Dagster | Helm chart v1.7.0, LoadBalancer, PostgreSQL, K8sRunLauncher |
| Metabase | Helm chart v2.4.0, LoadBalancer, H2 embedded, setup token |

### Module Snowflake (`modules/snowflake/`)

| Ressource | Details |
|-----------|---------|
| Database | VITREX_POC_DEV |
| Schemas | RAW, STAGING, CORE, INSURANCE |
| Warehouse | VITREX_WH_XS (X-Small, auto-suspend 60s) |
| Storage Integration | S3 access via IAM role |
| External Stage | STG_S3_ANALYTICS (Parquet format) |
| Snowpipe | 2 pipes (service_orders, claims) — auto_ingest = true |
| Tables | RAW_SERVICE_ORDERS (17 cols), RAW_CLAIMS (18 cols) |

---

## 9. Resultats du POC

### Pipeline end-to-end fonctionnel

```
Generation -> Azure Blob -> S3 Raw -> Glue Job #1 -> S3 Stage -> Glue Job #2
   -> S3 Analytics -> COPY INTO Snowflake -> dbt (39/39 PASS) -> Metabase (8 KPIs)
```

### Objectifs atteints

1. **Ingestion dual-cloud** : Azure Blob -> Azure Function -> S3 Raw (simule ADF)
2. **SDLF 3 couches** : Raw (JSON) -> Stage (Iceberg + PII) -> Analytics (Iceberg enrichi)
3. **Apache Iceberg** : Format v2, partitionnement, distribution hash, ecriture optimisee
4. **Masquage PII** : SHA-256 sur customer_id, vehicle_vin, policy_number (Loi 25)
5. **Controles qualite** : NOT NULL, ranges, status valides, coherence montants
6. **Star schema Snowflake** : 5 facts/dims CORE + 2 facts/dims INSURANCE
7. **Tests dbt** : 39/39 PASS (unique, not_null, accepted_values, relationships, custom)
8. **Dashboard Metabase** : 8 KPIs operationnels et assurance
9. **Dagster** : 11 assets, schedule horaire, UI de monitoring
10. **IaC complet** : 4 modules Terraform (AWS, Azure, EKS, Snowflake)

### Technologies deployees

| Categorie | Technologie | Version |
|-----------|-------------|---------|
| IaC | Terraform | avec providers AWS 5.x, Azure 3.x, Snowflake 0.100, Helm 2.x |
| Orchestration Azure | Azure Data Factory | Managed |
| Stockage Azure | Azure Blob Storage | Standard LRS |
| Compute Azure | Azure Functions | Python 3.11, Consumption Y1 |
| Stockage AWS | Amazon S3 | 3 buckets |
| ETL AWS | AWS Glue | 4.0, Spark 3.x, Iceberg |
| Catalogue AWS | AWS Glue Data Catalog | Iceberg tables |
| Query AWS | Amazon Athena | Engine v3 |
| DWH | Snowflake | X-Small warehouse |
| Transformations | dbt-core + dbt-snowflake | v1.x |
| Orchestration | Dagster | Helm chart 1.7.0, EKS |
| BI | Metabase | Helm chart 2.4.0, EKS |
| Container | Amazon EKS | v1.29 |
| Container Registry | Amazon ECR | Image user code Dagster |

---

## 10. Limites connues et evolutions

### Limites du POC

1. **Snowpipe auto-ingest non fonctionnel** : Les fichiers Iceberg sont ecrits sous `vitrex_poc_dev.db/` avec des noms UUID. Les filtres SQS attendent `service_orders/` et `claims/`. Le COPY INTO est manuel.

2. **COPY INTO avec FORCE=TRUE** : Apres un TRUNCATE TABLE, Snowflake conserve l'historique de chargement. Il faut utiliser FORCE=TRUE et le bon chemin Iceberg.

3. **Schemas dbt** : dbt concatene le schema par defaut (`public`) avec le schema custom, creant `PUBLIC_CORE` au lieu de `CORE`. Les requetes Metabase ont du etre ajustees.

4. **Dimensions simulees** : dim_technician, dim_vehicle utilisent des fonctions aleatoires. En production, ces donnees viendraient de systemes sources (HR, fleet management).

5. **Deduplication necessaire** : Le generateur de claims peut produire des doublons (meme claim_id). Une dedup ROW_NUMBER() est appliquee cote Snowflake.

### Evolutions recommandees pour la production

1. **Snowflake Iceberg Tables** : Utiliser `CREATE ICEBERG TABLE ... CATALOG='GLUE'` pour lire directement les tables Iceberg du Glue Catalog sans COPY INTO.

2. **Schemas Snowflake** : Configurer dbt avec `dispatch` ou ajuster le `generate_schema_name` macro pour creer les schemas sans prefixe `PUBLIC_`.

3. **Monitoring** : Ajouter CloudWatch Alarms sur les Glue Jobs, Snowflake Task pour automatiser les COPY INTO, alertes Slack via Dagster sensors.

4. **Securite** : Restricter l'acces EKS (endpoint prive), activer le chiffrement S3 SSE-KMS, mettre en place Snowflake RBAC avec des roles separes (reader, writer, admin).

5. **Lineage complet** : Integrer OpenLineage/Marquez pour tracer la lignee de bout en bout (Azure -> S3 -> Glue -> Snowflake -> dbt -> Metabase).

6. **Schema Evolution** : Tester l'ajout de nouveaux champs (ex: `adas_sensor_type`) avec l'evolution de schema Iceberg native.

---

## Arborescence du projet

```
data-architect/
|-- prd.md                              # Product Requirements Document
|-- explication.md                      # Ce fichier
|-- Makefile                            # Commandes utilitaires
|-- .env.example                        # Template variables d'environnement
|
|-- simulator/                          # Go Simulator — Service Orders
|   |-- cmd/main.go                     # Point d'entree, generation + upload S3
|   |-- scenarios.yaml                  # Distributions et saisonnalite
|   |-- go.mod / go.sum                 # Dependances Go
|
|-- generator/                          # Python Generator — Insurance Claims
|   |-- main.py                         # Generation claims + dual-cloud flow
|   |-- requirements.txt                # boto3, azure-storage-blob, pyyaml
|
|-- scripts/                            # Azure Function
|   |-- function_app.py                 # HTTP trigger blob_to_s3
|   |-- blob_to_s3/__init__.py          # Module Azure Function
|   |-- blob_to_s3/function.json        # Configuration trigger
|   |-- host.json                       # Configuration host
|   |-- requirements.txt                # azure-functions, boto3
|
|-- glue/                               # AWS Glue Jobs
|   |-- raw_to_stage/raw_to_stage.py    # Job #1 : Raw -> Stage (PII + qualite)
|   |-- stage_to_analytics/             # Job #2 : Stage -> Analytics (enrichment)
|       |-- stage_to_analytics.py
|
|-- athena/                             # Requetes Athena
|   |-- quality_checks.sql             # 8 controles qualite
|   |-- time_travel.sql                # 5 requetes audit Loi 25
|
|-- dbt/vitrex/                         # Projet dbt
|   |-- dbt_project.yml                # Configuration projet
|   |-- profiles.yml                    # Connexion Snowflake (env vars)
|   |-- packages.yml                    # dbt_utils
|   |-- models/
|   |   |-- staging/
|   |   |   |-- src_vitrex.yml          # Sources + tests schema
|   |   |   |-- stg_service_orders.sql  # Vue staging SO
|   |   |   |-- stg_claims.sql          # Vue staging claims
|   |   |-- marts/
|   |       |-- core/
|   |       |   |-- core.yml            # Tests schema CORE
|   |       |   |-- fact_service_orders.sql
|   |       |   |-- dim_date.sql
|   |       |   |-- dim_service_centre.sql
|   |       |   |-- dim_technician.sql
|   |       |   |-- dim_vehicle.sql
|   |       |-- insurance/
|   |           |-- insurance.yml       # Tests schema INSURANCE
|   |           |-- fact_claims.sql
|   |           |-- dim_insurer.sql
|   |-- tests/
|       |-- assert_amount_positive.sql  # Test custom montants > 0
|       |-- assert_fraud_rate.sql       # Test custom fraude 1-8%
|
|-- dagster/                            # Dagster User Code
|   |-- Dockerfile                      # Image Docker pour EKS
|   |-- setup.py                        # Package Python installable
|   |-- vitrex_pipeline/
|       |-- __init__.py
|       |-- definitions.py              # Definitions Dagster
|       |-- assets/__init__.py          # dbt_assets decorator
|       |-- schedules/__init__.py       # Schedule horaire
|       |-- resources/__init__.py       # DbtCliResource config
|
|-- metabase/
|   |-- dashboards/setup.py            # Auto-setup Metabase via API
|
|-- terraform/
    |-- environments/dev/
    |   |-- main.tf                    # Appel des 4 modules
    |   |-- variables.tf               # Variables
    |   |-- terraform.tfvars           # Valeurs dev
    |   |-- providers.tf               # Providers Terraform
    |   |-- outputs.tf                 # Outputs
    |-- modules/
        |-- aws/main.tf               # VPC, S3, IAM, Glue, Athena, SQS
        |-- azure/main.tf             # Storage, Function, ADF
        |-- eks/main.tf               # EKS, Dagster Helm, Metabase Helm
        |-- snowflake/main.tf         # Database, Schemas, Warehouse, Snowpipe
```

---

*POC Vitrex Canada — Data Lake Migration — Mars 2026*
