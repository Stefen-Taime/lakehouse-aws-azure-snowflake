from dagster import AssetExecutionContext
from dagster_dbt import DbtCliResource, dbt_assets

from ..resources import dbt_project_dir


@dbt_assets(manifest=dbt_project_dir / "target" / "manifest.json")
def vitrex_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """
    All dbt models as Dagster assets.
    Each dbt model (staging views, fact tables, dimension tables)
    becomes a trackable asset in Dagster's UI.
    """
    yield from dbt.cli(["build"], context=context).stream()
