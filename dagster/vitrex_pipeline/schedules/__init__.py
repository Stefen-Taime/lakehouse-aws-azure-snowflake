from dagster import ScheduleDefinition, DefaultScheduleStatus

from ..assets import vitrex_dbt_assets

# Run dbt build every hour
dbt_hourly_schedule = ScheduleDefinition(
    name="dbt_hourly_schedule",
    target=vitrex_dbt_assets,
    cron_schedule="0 * * * *",  # Every hour
    default_status=DefaultScheduleStatus.RUNNING,
)
