"""
Metabase Auto-Setup Script
Configures Snowflake connection and creates KPI dashboards via Metabase API.
Run after Metabase is deployed and accessible.

Usage:
    python setup.py --metabase-url http://<metabase-lb-url> --setup-token vitrex-poc-setup-token
"""

import argparse
import json
import os
import sys
import time

import requests


# ──────────────────────────────────────────────
# Metabase API helpers
# ──────────────────────────────────────────────

class MetabaseClient:
    def __init__(self, base_url: str, session_token: str = None):
        self.base_url = base_url.rstrip("/")
        self.session_token = session_token

    def _headers(self):
        h = {"Content-Type": "application/json"}
        if self.session_token:
            h["X-Metabase-Session"] = self.session_token
        return h

    def post(self, endpoint: str, data: dict) -> dict:
        r = requests.post(
            f"{self.base_url}/api{endpoint}",
            headers=self._headers(),
            json=data,
        )
        r.raise_for_status()
        return r.json()

    def get(self, endpoint: str) -> dict:
        r = requests.get(
            f"{self.base_url}/api{endpoint}",
            headers=self._headers(),
        )
        r.raise_for_status()
        return r.json()


# ──────────────────────────────────────────────
# Setup
# ──────────────────────────────────────────────

def setup_metabase(base_url: str, setup_token: str):
    client = MetabaseClient(base_url)

    # 1. Initial setup
    print("1. Running initial setup...")
    admin_email = os.getenv("METABASE_ADMIN_EMAIL", "admin@vitrex.ca")
    admin_password = os.getenv("METABASE_ADMIN_PASSWORD", "VitrexPOC2026!")

    setup_payload = {
        "token": setup_token,
        "user": {
            "email": admin_email,
            "password": admin_password,
            "first_name": "Vitrex",
            "last_name": "Admin",
            "site_name": "Vitrex Canada POC",
        },
        "prefs": {
            "site_name": "Vitrex Canada POC",
            "allow_tracking": False,
        },
    }

    try:
        client.post("/setup", setup_payload)
        print("   Setup completed")
    except requests.exceptions.HTTPError as e:
        if e.response.status_code == 403:
            print("   Already set up, logging in...")
        else:
            raise

    # 2. Login
    print("2. Logging in...")
    login_resp = client.post("/session", {
        "username": admin_email,
        "password": admin_password,
    })
    client.session_token = login_resp["id"]
    print("   Logged in")

    # 3. Add Snowflake database
    print("3. Adding Snowflake connection...")
    db_payload = {
        "name": "Vitrex Snowflake",
        "engine": "snowflake",
        "details": {
            "account": os.getenv("SNOWFLAKE_ACCOUNT"),
            "user": os.getenv("SNOWFLAKE_USER"),
            "password": os.getenv("SNOWFLAKE_PASSWORD"),
            "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "VITREX_WH_XS"),
            "db": os.getenv("SNOWFLAKE_DATABASE", "VITREX_POC_DEV"),
            "role": os.getenv("SNOWFLAKE_ROLE", "SYSADMIN"),
            "schema-filters-type": "all",
        },
        "auto_run_queries": True,
        "is_full_sync": True,
    }
    db_resp = client.post("/database", db_payload)
    db_id = db_resp["id"]
    print(f"   Database added (ID: {db_id})")

    # Wait for sync
    print("   Waiting for schema sync...")
    time.sleep(15)

    # 4. Create dashboard
    print("4. Creating KPI dashboard...")
    dashboard = client.post("/dashboard", {
        "name": "Vitrex Canada — KPIs Operationnels",
        "description": "POC Data Lake Migration — Service Orders & Insurance Claims",
    })
    dash_id = dashboard["id"]
    print(f"   Dashboard created (ID: {dash_id})")

    # 5. Add cards (questions) to dashboard
    print("5. Adding KPI cards...")

    questions = [
        {
            "name": "Jobs completes aujourd'hui",
            "query": {
                "database": db_id,
                "type": "native",
                "native": {
                    "query": """
                        SELECT COUNT(*) AS jobs_completed
                        FROM CORE.FACT_SERVICE_ORDERS
                        WHERE status_final = 'COMPLETED'
                          AND date_key = CURRENT_DATE
                    """,
                },
            },
            "display": "scalar",
        },
        {
            "name": "Taux de completion",
            "query": {
                "database": db_id,
                "type": "native",
                "native": {
                    "query": """
                        SELECT
                            ROUND(
                                COUNT(CASE WHEN status_final = 'COMPLETED' THEN 1 END)::FLOAT
                                / NULLIF(COUNT(*), 0) * 100, 1
                            ) AS completion_rate_pct
                        FROM CORE.FACT_SERVICE_ORDERS
                        WHERE date_key >= CURRENT_DATE - 7
                    """,
                },
            },
            "display": "scalar",
        },
        {
            "name": "Revenus par province (7 derniers jours)",
            "query": {
                "database": db_id,
                "type": "native",
                "native": {
                    "query": """
                        SELECT
                            province,
                            ROUND(SUM(amount_charged_cad), 2) AS total_revenue_cad
                        FROM CORE.FACT_SERVICE_ORDERS
                        WHERE date_key >= CURRENT_DATE - 7
                        GROUP BY province
                        ORDER BY total_revenue_cad DESC
                    """,
                },
            },
            "display": "bar",
        },
        {
            "name": "Ratio reparation vs remplacement",
            "query": {
                "database": db_id,
                "type": "native",
                "native": {
                    "query": """
                        SELECT
                            service_type,
                            COUNT(*) AS count
                        FROM CORE.FACT_SERVICE_ORDERS
                        WHERE date_key >= CURRENT_DATE - 7
                        GROUP BY service_type
                    """,
                },
            },
            "display": "pie",
        },
        {
            "name": "Claims ouverts en attente",
            "query": {
                "database": db_id,
                "type": "native",
                "native": {
                    "query": """
                        SELECT COUNT(*) AS open_claims
                        FROM INSURANCE.FACT_CLAIMS
                        WHERE status_final IN ('OPEN', 'APPROVED')
                    """,
                },
            },
            "display": "scalar",
        },
        {
            "name": "Delai moyen settlement par assureur",
            "query": {
                "database": db_id,
                "type": "native",
                "native": {
                    "query": """
                        SELECT
                            insurer_key AS insurer,
                            ROUND(AVG(days_to_settlement), 1) AS avg_days
                        FROM INSURANCE.FACT_CLAIMS
                        WHERE status_final = 'SETTLED'
                        GROUP BY insurer_key
                        ORDER BY avg_days
                    """,
                },
            },
            "display": "bar",
        },
        {
            "name": "Taux fraude detectee",
            "query": {
                "database": db_id,
                "type": "native",
                "native": {
                    "query": """
                        SELECT
                            ROUND(
                                COUNT(CASE WHEN fraud_flag = TRUE THEN 1 END)::FLOAT
                                / NULLIF(COUNT(*), 0) * 100, 2
                            ) AS fraud_rate_pct
                        FROM INSURANCE.FACT_CLAIMS
                    """,
                },
            },
            "display": "scalar",
        },
        {
            "name": "Montant moyen ADAS vs standard",
            "query": {
                "database": db_id,
                "type": "native",
                "native": {
                    "query": """
                        SELECT
                            CASE WHEN adas_required THEN 'ADAS' ELSE 'Standard' END AS type,
                            ROUND(AVG(amount_charged_cad), 2) AS avg_amount_cad
                        FROM CORE.FACT_SERVICE_ORDERS
                        WHERE service_type = 'REPLACE' AND glass_type = 'WINDSHIELD'
                        GROUP BY adas_required
                    """,
                },
            },
            "display": "bar",
        },
    ]

    col = 0
    row = 0
    for i, q in enumerate(questions):
        # Create saved question
        card = client.post("/card", {
            "name": q["name"],
            "dataset_query": q["query"],
            "display": q["display"],
            "visualization_settings": {},
        })

        # Add to dashboard
        width = 6 if q["display"] in ("bar", "pie", "line") else 4
        height = 4 if q["display"] in ("bar", "pie", "line") else 3

        client.post(f"/dashboard/{dash_id}/cards", {
            "cardId": card["id"],
            "row": row,
            "col": col,
            "size_x": width,
            "size_y": height,
        })

        col += width
        if col >= 12:
            col = 0
            row += height

        print(f"   Added: {q['name']}")

    print(f"\nDashboard ready at: {base_url}/dashboard/{dash_id}")
    print("Done.")


# ──────────────────────────────────────────────
# CLI
# ──────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Metabase auto-setup for Vitrex POC")
    parser.add_argument("--metabase-url", required=True, help="Metabase base URL")
    parser.add_argument("--setup-token", default="vitrex-poc-setup-token")
    args = parser.parse_args()

    setup_metabase(args.metabase_url, args.setup_token)
