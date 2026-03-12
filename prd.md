# PRD — POC Data Lake Migration : Vitrex Canada
**Version** 1.0 | **Date** Mars 2026 | **Auteur** Taime  
**Contrat** 12+ mois via Nexum | **Stack** Dual-cloud ADF Azure + AWS Glue + Iceberg + Snowflake

---

## 1. Contexte Métier

### 1.1 Problème à Résoudre

Vitrex Canada opère 325+ centres de service (QuickGlass, ClearView, PrimeAuto Glass) à travers 10 provinces canadiennes, traitant un volume estimé de **600,000 à 800,000 jobs par an**. Deux domaines de données critiques alimentent aujourd'hui un entrepôt SQL Server on-premise via des jobs SSIS développés sur plusieurs années :

**Domaine 1 — Service Orders** : toutes les interventions de réparation et remplacement de vitres, de la prise de rendez-vous à la complétion du job par le technicien. Le système source est le POS des centres de service couplé à l'application mobile technicien (MRM). Les données sont insérées, mises à jour (changements de statut) et fermées selon un cycle de vie clair.

**Domaine 2 — Insurance Claims** : la réconciliation financière avec les 200+ partenaires assureurs. Un claim suit un cycle FNOL → Approval → Job Completed → Invoice Submitted → Settled. La facturation B2B avec les assureurs représente ~60–70% du revenu total. Les rapports de réconciliation sont aujourd'hui produits en J+1 via SSIS → SQL Server → SSRS/Power BI.

### 1.2 Limitations du Système Actuel

- **Fraîcheur des données** : les rapports assureurs et tableaux de bord opérationnels sont en J+1. Impossible de détecter un pic d'incidents en temps réel (tempête hivernale, grêle) pour ajuster le dispatch des techniciens.
- **Scalabilité** : SQL Server on-premise ne peut pas absorber les requêtes analytiques concurrentes pendant les pics saisonniers (printemps — dégel, automne — première neige).
- **Maintenance SSIS** : les packages SSIS sont écrits en C# avec peu de documentation. Chaque modification est risquée. L'ajout d'un nouveau champ ADAS dans le système source requiert plusieurs jours de travail.
- **Non-conformité cadre global** : Vitrex International (via SafeShield US) pousse un standard data lake AWS + Snowflake. Vitrex Canada est en retard sur cet alignement.
- **Conformité Loi 25** : aucun mécanisme de classification PII, de masquage dynamique ou de traçabilité des accès aux données clients dans l'environnement actuel.

### 1.3 Objectif du POC

Démontrer la viabilité technique et économique de la migration du pipeline Service Orders + Insurance Claims vers une architecture data lake moderne dual-cloud (ADF Azure + AWS Glue + Apache Iceberg + Snowflake), conforme au cadre global Vitrex International et à la Loi 25 du Québec.

---

## 2. Périmètre du POC

### 2.1 Ce qui est démontré

- Ingestion dual-cloud : ADF Azure comme orchestrateur, écriture vers ADLS Gen2 puis transfert vers S3 AWS via Linked Service
- Pipeline AWS Glue SDLF 3 couches avec Apache Iceberg (Raw → Stage → Analytics)
- MERGE INTO Iceberg natif pour gérer les mises à jour de statut (claims qui passent de OPEN à SETTLED à CLOSED)
- Time travel Iceberg pour audit Loi 25 (`SELECT * AS OF TIMESTAMP`)
- AWS Glue Data Catalog avec tags PII pour gouvernance colonnes
- Athena comme moteur de validation qualité avant chargement Snowflake
- Snowpipe pour ingestion continue vers Snowflake
- dbt pour transformation star schema
- Power BI / Superset pour dashboard KPIs

### 2.2 Ce qui n'est pas démontré

- Intégration réelle Guidewire ClaimCenter (simulé par générateur)
- ADF Integration Runtime self-hosted vers SQL Server on-premise (simulé)
- Informatica MDM (hors périmètre POC)
- Workday HR data (hors périmètre POC)

---

## 3. Architecture Technique

### 3.1 Vue d'ensemble

```
[Go Simulator]                    [Python Generator]
Service Orders                    Insurance Claims
(flux continu, 15min intervals)   (batch quotidien J+1 simulation)
        ↓                                  ↓
─────────────────── AZURE ─────────────────────────
ADF Pipeline #1                   ADF Pipeline #2
Trigger : Schedule 15min          Trigger : Schedule 0h00 quotidien
Copy Activity                     Copy Activity
→ S3 Raw directement              → S3 Raw directement
  (via S3 Linked Service ADF)       (via S3 Linked Service ADF)

─────────────────── AWS ────────────────────────────
S3 Raw             (JSON brut — immutable, partitionné date/heure)
        ↓  AWS Glue Job #1 (SDLF Layer 0→1)
S3 Stage           (Iceberg table — MERGE INTO, partitionné date/centre/brand)
        ↓  AWS Glue Job #2 (SDLF Layer 1→2)
S3 Analytics       (Iceberg table — star schema dénormalisé)
        ↓
Glue Data Catalog  (catalogue + tags PII colonnes sensibles)
        ↓
Athena             (validation qualité — assertions + time travel audit)
        ↓
Snowpipe           (ingestion continue vers Snowflake)
        ↓  dbt transformations
Snowflake          (fact_service_orders, fact_claims + dimensions)
        ↓
Power BI / Superset (dashboard KPIs)
```

### 3.2 Justification des Choix Techniques

**ADF comme orchestrateur (Azure)** : fidèle au mandat Nexum qui exige ADF fort. ADF dispose d'un connecteur S3 natif (Linked Service S3) — il écrit directement sur S3 sans passer par ADLS Gen2, évitant un hop inutile et des coûts d'egress double. Le rôle d'Azure se limite à l'orchestration et au scheduling, pas au stockage intermédiaire.

**AWS Glue SDLF** : framework explicitement mentionné dans l'offre BI Business Analyst de Vitrex Canada. Démontre la maîtrise du framework standard AWS pour data lakes enterprise.

**Apache Iceberg à la place de Parquet statique** : les claims changent de statut plusieurs fois (OPEN → APPROVED → COMPLETED → SETTLED → CLOSED). Iceberg MERGE INTO évite la réécriture complète de partitions à chaque mise à jour. Le time travel permet l'audit Loi 25 sans infrastructure supplémentaire.

**Snowflake comme DWH** : stack confirmé Vitrex Canada. Snowpipe pour ingestion quasi-temps réel depuis S3, compatible avec le standard groupe Vitrex International.

**dbt pour transformations** : pratique standard de l'industrie, aligné avec les équipes data modernes. Génère automatiquement la documentation et la lignée des données.

---

## 4. Modèle de Données

### 4.1 Domaine Service Orders

#### Entités Source (Go Simulator)

| Champ | Type | Description | PII |
|---|---|---|---|
| work_order_id | STRING | Identifiant unique du job | Non |
| created_at | TIMESTAMP | Horodatage création | Non |
| updated_at | TIMESTAMP | Dernière mise à jour | Non |
| status | STRING | SCHEDULED / IN_PROGRESS / COMPLETED / CANCELLED / ESCALATED | Non |
| service_centre_id | STRING | Identifiant centre de service | Non |
| brand | STRING | QUICK_GLASS / CLEARVIEW / PRIMEAUTO_GLASS / NOVEX | Non |
| province | STRING | QC / ON / BC / AB / MB / SK / NS / NB / NL / PE | Non |
| technician_id | STRING | Identifiant technicien | Non |
| customer_id | STRING | Identifiant client (hashé dans Stage) | **OUI** |
| vehicle_vin | STRING | VIN véhicule (masqué dans Stage) | **OUI** |
| glass_type | STRING | WINDSHIELD / SIDE_WINDOW / REAR_WINDOW / SUNROOF | Non |
| service_type | STRING | REPAIR / REPLACE | Non |
| adas_required | BOOLEAN | Recalibration ADAS nécessaire | Non |
| job_duration_minutes | INTEGER | Durée réelle du job | Non |
| amount_charged_cad | DECIMAL | Montant facturé en CAD | Non |
| payment_type | STRING | INSURANCE / CASH / CORPORATE | Non |
| insurer_code | STRING | Code assureur (si payment_type = INSURANCE) | Non |

#### Star Schema Snowflake — Service Orders

- **fact_service_orders** : work_order_id, date_key, centre_key, technician_key, vehicle_key, glass_type, service_type, adas_required, job_duration_minutes, amount_charged_cad, payment_type, insurer_code, status_final
- **dim_service_centre** : centre_id, brand, city, province, address, capacity_bays
- **dim_technician** : technician_id, certification_level, hire_date, province_licensed
- **dim_vehicle** : vehicle_key, make, model, year, has_adas, glass_complexity_tier
- **dim_date** : date_key, date, day_of_week, week, month, quarter, year, is_holiday_ca, season

### 4.2 Domaine Insurance Claims

#### Entités Source (Python Generator)

| Champ | Type | Description | PII |
|---|---|---|---|
| claim_id | STRING | Identifiant unique du claim | Non |
| work_order_id | STRING | FK vers service order | Non |
| fnol_timestamp | TIMESTAMP | First Notice of Loss | Non |
| status | STRING | OPEN / APPROVED / COMPLETED / INVOICE_SUBMITTED / SETTLED / REJECTED / DISPUTED | Non |
| insurer_code | STRING | Code assureur (ex: INTACT, TD, DESJARDINS, BELAIRDIRECT) | Non |
| policy_number | STRING | Numéro de police (hashé dans Stage) | **OUI** |
| customer_id | STRING | Identifiant client (hashé dans Stage) | **OUI** |
| deductible_cad | DECIMAL | Franchise applicable | Non |
| claim_amount_cad | DECIMAL | Montant réclamé | Non |
| approved_amount_cad | DECIMAL | Montant approuvé | Non |
| glass_type | STRING | WINDSHIELD / SIDE_WINDOW / REAR_WINDOW / SUNROOF | Non |
| service_type | STRING | REPAIR / REPLACE | Non |
| glass_oem_or_oeq | STRING | OEM / OEQ (Original Equipment Equivalent) | Non |
| adas_recalibration | BOOLEAN | Recalibration ADAS incluse | Non |
| province | STRING | Province du véhicule assuré | Non |
| fraud_flag | BOOLEAN | Indicateur fraude (simulé) | Non |
| days_to_approval | INTEGER | Délai FNOL → approbation en jours | Non |
| days_to_settlement | INTEGER | Délai approbation → paiement en jours | Non |

#### Star Schema Snowflake — Claims

- **fact_claims** : claim_id, work_order_id, date_key, insurer_key, centre_key, vehicle_key, status_final, deductible_cad, claim_amount_cad, approved_amount_cad, delta_amount_cad, adas_recalibration, days_to_approval, days_to_settlement, fraud_flag
- **dim_insurer** : insurer_code, insurer_name, tier (PREFERRED / STANDARD / OCCASIONAL), province_coverage, direct_billing_enabled
- **dim_date** : partagée avec service orders

---

## 5. Règles Métier et Distributions Calibrées

### 5.1 Service Orders — Règles Métier

**Cycle de vie d'un work order :**
```
SCHEDULED → IN_PROGRESS → COMPLETED  (cas nominal)
SCHEDULED → CANCELLED                (client annule)
IN_PROGRESS → ESCALATED → COMPLETED  (pièce manquante, véhicule complexe)
```

**Règle réparation vs remplacement :**
- Réparation possible si : dommage < taille d'un loonie ($1 CAD), hors champ de vision conducteur, à plus de 4 cm du bord, moins de 3 impacts
- Taux cible POC : **30% REPAIR / 70% REPLACE** (calibré industrie Canada — hivers sévères)
- Exception : ADAS présent → toujours REPLACE si la caméra frontale est affectée

**Durées job (calibrées terrain) :**
- REPAIR windshield : 30–45 minutes
- REPLACE windshield standard : 120–180 minutes
- REPLACE windshield + ADAS recalibration : 180–240 minutes
- REPLACE side/rear window : 60–90 minutes
- REPLACE sunroof : 120–240 minutes

**Montants facturés (calibrés Canada 2024) :**
- Réparation chip : $80–150 CAD
- Remplacement windshield standard (OEQ) : $300–600 CAD
- Remplacement windshield véhicule ADAS standard : $600–1,000 CAD
- Remplacement windshield ADAS + recalibration : $900–1,500 CAD
- Remplacement luxury/véhicule premium : $1,500–4,000 CAD
- Remplacement side/rear window : $200–500 CAD

**Distribution ADAS :** 45% des véhicules 2020+ ont des systèmes ADAS actifs (croissance rapide — calibré tendances constructeurs Canada)

**Distribution par type de paiement :**
- INSURANCE : 65% (assurance comprehensive très répandue au Canada)
- CASH : 25% (franchise > coût réparation, propriétaire assume)
- CORPORATE : 10% (flottes d'entreprises, Vanfax B2B)

**Saisonnalité (multipliée sur volume de base) :**
- Printemps (mars–avril) : ×1.4 (dégel → gravillons → chips)
- Été (juin–août) : ×0.9 (moins de dommages thermiques)
- Automne (sept–oct) : ×1.2 (première neige, grêle)
- Hiver (nov–fév) : ×1.1 (gel aggrave les chips existants)

**Volume Go Simulator :**
- Base : 8–12 jobs/jour/centre actif
- Goroutines : create_job, assign_technician, update_status, complete_or_escalate
- Intervalle d'émission : toutes les 15 minutes (batch ADF trigger)

### 5.2 Insurance Claims — Règles Métier

**Cycle de vie d'un claim :**
```
OPEN → APPROVED → COMPLETED → INVOICE_SUBMITTED → SETTLED  (cas nominal ~75%)
OPEN → REJECTED                                             (~8% — franchise > montant, exclusion)
OPEN → APPROVED → DISPUTED                                  (~5% — désaccord montant)
OPEN → [timeout 30 jours]                                   (~2% — client abandonne)
```

**Délais SLA (calibrés industrie Canada) :**
- FNOL → Approval : 0 jours (réparation chip, approbation automatique) à 3 jours (remplacement avec ADAS)
- Approval → Job Completed : 1–5 jours ouvrables (délai pièces, disponibilité technicien)
- Job Completed → Invoice Submitted : 0–2 jours (facturation directe ou différée)
- Invoice Submitted → Settled : 15–30 jours (délai paiement assureur selon tier)

**Montants et franchises (calibrés Canada 2024) :**
- Franchise typique : $200 CAD (réparation), $250–500 CAD (remplacement)
- Zero-deductible endorsement : disponible pour ~30% des polices (populaire en Alberta, Saskatchewan — routes gravillonnées)
- Montant approuvé vs réclamé : delta moyen de -8% (négociation OEM vs OEQ, tarifs négociés assureurs)
- Montant moyen claim remplacement windshield : $550 CAD (après franchise, avant ajustement)
- Montant moyen claim windshield + ADAS : $1,100 CAD

**Distribution par assureur (assureurs fictifs basés sur le marché QC/Canada) :**
- INTACT : 25% (leader marché Canada)
- TD_INSURANCE : 18%
- DESJARDINS : 15% (dominant QC)
- BELAIRDIRECT : 10%
- COOPERATORS : 8%
- AVIVA : 7%
- RSA : 5%
- AUTRES : 12%

**Tiers assureurs Vitrex Canada :**
- PREFERRED : facturation directe, approbation automatique, SLA 15 jours settlement
- STANDARD : facturation directe, approbation semi-manuelle, SLA 30 jours
- OCCASIONAL : facturation par le client, remboursement indirect

**Règles fraude (fraud_flag simulé) :**
- Taux de base : 3% des claims (estimation conservatrice auto glass Canada)
- Indicateurs de fraude simulés : même customer_id + claim_amount élevé + délai FNOL très court (< 1h) + province à risque + véhicule luxury
- Agrégation : >2 claims/client/12 mois déclenche flag automatique

**Distribution provinciale (calibrée population + parc automobile) :**
- ON : 38% | QC : 23% | BC : 13% | AB : 12% | MB : 4% | SK : 3% | NS : 3% | Autres : 4%

---

## 6. Validation Qualité — Règles de Contrôle

### 6.1 Contrôles Couche Raw → Stage (Glue Job #1)

| Règle | Description | Seuil d'alerte |
|---|---|---|
| NOT NULL critical fields | work_order_id, created_at, status, service_centre_id, glass_type ne peuvent être NULL | 0 tolérance |
| Status valid values | Status dans l'énumération définie | 0 tolérance |
| Amount range check | amount_charged_cad entre $50 et $5,000 CAD | >1% d'anomalies → alerte |
| Duration range check | job_duration_minutes entre 20 et 300 minutes | >2% → alerte |
| Province valid values | Province dans la liste des 10 provinces canadiennes | 0 tolérance |
| Duplicate check | Pas de doublon sur work_order_id par partition date | >0.01% → alerte |
| PII masking | customer_id et vehicle_vin hashés SHA-256 avant écriture Stage | Automatique |
| Late arrival | Events arrivant avec plus de 24h de retard | Log + compteur |

### 6.2 Contrôles Couche Stage → Analytics (Glue Job #2)

| Règle | Description | Seuil d'alerte |
|---|---|---|
| Referential integrity | insurer_code dans fact_claims doit exister dans dim_insurer | >0.1% → alerte |
| Amount consistency | approved_amount_cad ≤ claim_amount_cad | 0 tolérance |
| SLA coherence | days_to_settlement ≥ days_to_approval | 0 tolérance |
| Temporal coherence | fnol_timestamp ≤ approval_timestamp ≤ completion_timestamp | 0 tolérance |
| Volume daily check | Écart >30% vs moyenne 7 jours glissants → anomalie volume | Alerte Slack/CloudWatch |
| Repair/Replace ratio | Ratio réparation doit rester entre 20% et 45% | Alerte si hors borne |
| Insurance split | % INSURANCE doit rester entre 55% et 75% | Alerte si hors borne |

### 6.3 Contrôles Iceberg (Time Travel + Audit Loi 25)

| Règle | Description |
|---|---|
| MERGE idempotency | Rejouer un batch deux fois produit le même résultat — test automatisé |
| Snapshot count | Chaque run Glue crée exactement 1 snapshot Iceberg — validation post-job |
| Retention policy | Snapshots conservés 90 jours minimum (Loi 25 — audit trail) |
| Time travel query | Requête AS OF TIMESTAMP J-30 doit retourner des résultats — test de non-régression |

### 6.4 Contrôles Snowflake (post-dbt)

| Test dbt | Description |
|---|---|
| unique | work_order_id unique dans fact_service_orders |
| not_null | Toutes les clés FK dans les facts sont NOT NULL |
| accepted_values | glass_type, service_type, status_final dans les valeurs attendues |
| relationships | fact_claims.insurer_code référence dim_insurer.insurer_code |
| custom : amount_positive | amount_charged_cad > 0 dans tous les faits |
| custom : fraud_rate | fraud_flag = TRUE entre 1% et 8% du total claims |

---

## 7. Métriques et KPIs du Dashboard

### 7.1 KPIs Opérationnels (Service Orders)

| Métrique | Définition | Fréquence |
|---|---|---|
| Jobs complétés aujourd'hui | COUNT(work_order_id) WHERE status = COMPLETED AND date = TODAY | Temps réel |
| Taux de complétion | COMPLETED / (COMPLETED + CANCELLED + ESCALATED) | Quotidien |
| Durée moyenne par type de service | AVG(job_duration_minutes) GROUP BY service_type, glass_type | Quotidien |
| Taux ADAS recalibration | SUM(adas_required) / COUNT(*) | Hebdomadaire |
| Top centres par volume | COUNT(jobs) GROUP BY service_centre_id | Hebdomadaire |
| Ratio réparation vs remplacement | COUNT(REPAIR) / COUNT(REPLACE) | Hebdomadaire |
| Revenus par province | SUM(amount_charged_cad) GROUP BY province | Mensuel |
| Taux escalade | ESCALATED / TOTAL | Mensuel |

### 7.2 KPIs Assurance (Insurance Claims)

| Métrique | Définition | Fréquence |
|---|---|---|
| Claims ouverts en attente | COUNT(claim_id) WHERE status IN (OPEN, APPROVED) | Temps réel |
| Délai moyen approval | AVG(days_to_approval) GROUP BY insurer_code | Hebdomadaire |
| Délai moyen settlement | AVG(days_to_settlement) GROUP BY insurer_code | Mensuel |
| Taux rejet par assureur | COUNT(REJECTED) / COUNT(*) GROUP BY insurer_code | Mensuel |
| Montant moyen approuvé vs réclamé | AVG(approved_amount_cad) / AVG(claim_amount_cad) | Mensuel |
| Revenus assurance vs cash | SUM(amount) GROUP BY payment_type | Mensuel |
| Taux fraude détectée | COUNT(fraud_flag = TRUE) / COUNT(*) | Mensuel |
| Claims ADAS premium | AVG(claim_amount_cad) WHERE adas_recalibration = TRUE | Mensuel |

### 7.3 KPIs Gouvernance (Loi 25 / Qualité)

| Métrique | Définition | Fréquence |
|---|---|---|
| Taux complétion masquage PII | % colonnes PII taguées dans Glue Catalog | À chaque run |
| Snapshots Iceberg actifs | COUNT(snapshots) dans les 90 derniers jours | Quotidien |
| Erreurs pipeline | COUNT(Glue job failures) | Temps réel |
| Fraîcheur données | NOW() - MAX(updated_at) dans Snowflake | Temps réel |
| Volume ingéré quotidien | SUM(records) par couche Raw/Stage/Analytics | Quotidien |

---

## 8. Scénarios de Test (scenarios.yaml)

### 8.1 Scénarios Temporels et Saisonniers

| Scénario | Description | Paramètres |
|---|---|---|
| T-01 Pic printanier | Simulation dégel mars-avril — volume ×1.4 | multiplier: 1.4, saison: SPRING |
| T-02 Tempête grêle | Pic soudain sur Ontario/QC — volume ×3 sur 48h | multiplier: 3.0, duration_hours: 48, provinces: [ON, QC] |
| T-03 Nuit calme | Volume minimal (dimanche soir) | multiplier: 0.2, day: SUNDAY |
| T-04 Lundi matin post-tempête | Backlog accumulé le week-end | multiplier: 2.5, day: MONDAY |

### 8.2 Scénarios Métier

| Scénario | Description | Validation attendue |
|---|---|---|
| M-01 Claim cycle complet | OPEN → APPROVED → COMPLETED → SETTLED en 20 jours | fact_claims.status_final = SETTLED, days_to_settlement ≤ 20 |
| M-02 Claim rejeté | Franchise > montant claim | status = REJECTED, approved_amount_cad = 0 |
| M-03 Claim disputé | Désaccord montant ADAS recalibration | status = DISPUTED, delta_amount_cad > 200 CAD |
| M-04 Job escaladé | Pièce OEM indisponible | status = ESCALATED, job_duration_minutes > 240 |
| M-05 Zero-deductible | Client avec endorsement zero franchise | deductible_cad = 0, province IN [AB, SK] |
| M-06 ADAS recalibration | Remplacement windshield Tesla/BMW avec recalibration | adas_required = TRUE, amount_charged > 900 CAD |
| M-07 Corporate fleet | Parc véhicules entreprise (Vanfax B2B) | payment_type = CORPORATE, no insurer_code |

### 8.3 Scénarios de Fraude

| Scénario | Description | Flag attendu |
|---|---|---|
| F-01 Claims multiples | Même customer_id, 3 claims en 30 jours | fraud_flag = TRUE |
| F-02 FNOL suspect | Délai FNOL < 30 minutes après incident, montant élevé | fraud_flag = TRUE |
| F-03 Luxury repeat | Même VIN luxury, 2ème remplacement en 6 mois | fraud_flag = TRUE |
| F-04 Claim normal | Client ordinaire, 1 claim/an | fraud_flag = FALSE |

### 8.4 Scénarios Pipeline (Qualité Données)

| Scénario | Description | Comportement attendu |
|---|---|---|
| P-01 Late arrival | Event avec timestamp J-2 arrivant aujourd'hui | Ingéré, loggé, snapshot Iceberg correct |
| P-02 Duplicate event | Même work_order_id envoyé deux fois | MERGE INTO Iceberg = idempotent, 1 seul enregistrement |
| P-03 Status update | work_order IN_PROGRESS → COMPLETED | MERGE INTO met à jour le statut, time travel conserve J-1 |
| P-04 Schema evolution | Nouveau champ adas_sensor_type ajouté | Iceberg schema evolution sans downtime pipeline |
| P-05 Missing PII | customer_id NULL dans la source | Bloqué couche Raw → Stage, alerte CloudWatch |
| P-06 Volume anomaly | 0 jobs reçus pendant 1h | Alerte CloudWatch — pipeline ou source en panne |

### 8.5 Scénarios Time Travel / Audit Loi 25

| Scénario | Description | Query de validation |
|---|---|---|
| L-01 Audit J-7 | Reconstituer l'état d'un claim il y a 7 jours | SELECT * FROM claims FOR VERSION AS OF [snapshot_7d] |
| L-02 Audit avant correction | Avant/après correction d'une erreur de montant | Comparaison 2 snapshots Iceberg |
| L-03 Droit à l'effacement | Simuler suppression données client (Loi 25) | UPDATE + nouveau snapshot, données masquées dans Analytics |

---

## 9. Coûts Estimés

| Composant | Configuration | Coût/heure |
|---|---|---|
| ADF Azure | 2 pipelines, 4 activités Copy vers S3, DIU standards | ~$0.20 |
| AWS Glue | 2 jobs × 2 DPU × G.1X | ~$0.44 |
| S3 | 3 buckets Raw/Stage/Analytics (~10 GB POC) | ~$0.05 |
| Glue Data Catalog | < 1M objets | Gratuit |
| Athena | Validation qualité (~50 requêtes/jour × 100MB) | ~$0.05 |
| Snowflake | XS Warehouse, Snowpipe, 1GB storage | ~$0.60 |
| EC2 t3.small | Dashboard Superset ou simulation MRM | ~$0.02 |
| **TOTAL ESTIMÉ** | | **~$1.35–1.55/heure** |

---

## 10. Critères de Succès du POC

| Critère | Mesure | Cible |
|---|---|---|
| Fraîcheur données | Latence Raw → Snowflake disponible | < 30 minutes |
| Taux erreurs pipeline | % runs Glue sans erreur | > 99% |
| Idempotence MERGE | Résultat identique en rejouant un batch | 100% |
| Couverture qualité | % règles qualité passant en section 6 | 100% |
| Time travel | Requête AS OF J-7 retourne des résultats | Oui |
| PII masquage | 0 colonne PII non-taguée dans Glue Catalog | 100% |
| Star schema Snowflake | Toutes les tables dbt sans erreur de test | 100% |
| Dashboard | KPIs Section 7 visibles dans Power BI / Superset | Oui |

---

## 11. Livrables

| Livrable | Description |
|---|---|
| Go Simulator | Générateur service_orders multi-goroutines avec scenarios.yaml |
| Python Generator | Générateur insurance_claims batch avec distributions calibrées |
| ADF ARM Templates | 2 pipelines ADF exportés (JSON) avec S3 Linked Service — déployables |
| Glue Scripts | 2 jobs Glue SDLF (Layer 0→1 et Layer 1→2) avec Iceberg MERGE INTO |
| Glue Data Catalog | Définitions tables + tags PII colonnes sensibles |
| Athena Queries | Requêtes validation qualité + time travel audit |
| dbt Project | Models, tests, sources, documentation star schema |
| Snowflake DDL | Scripts création tables + Snowpipe setup |
| Dashboard | Power BI .pbix ou Superset dashboard exporté |
| README | Instructions déploiement end-to-end en < 30 minutes |

---

*Document de référence POC Vitrex Canada — v1.0 — Mars 2026*