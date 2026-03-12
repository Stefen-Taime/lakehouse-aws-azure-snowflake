from setuptools import find_packages, setup

setup(
    name="vitrex_pipeline",
    packages=find_packages(),
    install_requires=[
        "dagster",
        "dagster-dbt",
        "dagster-aws",
        "dbt-snowflake",
    ],
)
