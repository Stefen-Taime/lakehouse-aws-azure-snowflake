import os
from pathlib import Path

from dagster_dbt import DbtCliResource

# Path to dbt project
dbt_project_dir = Path(__file__).parent.parent.parent.parent / "dbt" / "vitrex"

dbt_resource = DbtCliResource(
    project_dir=os.fspath(dbt_project_dir),
    profiles_dir=os.fspath(dbt_project_dir),
)
