from dagster import Definitions

from .assets import vitrex_dbt_assets
from .resources import dbt_resource
from .schedules import dbt_hourly_schedule

defs = Definitions(
    assets=[vitrex_dbt_assets],
    schedules=[dbt_hourly_schedule],
    resources={
        "dbt": dbt_resource,
    },
)
