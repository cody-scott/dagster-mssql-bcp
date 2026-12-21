import polars as pl
from dagster import DailyPartitionsDefinition, Definitions, asset

from dagster_mssql_bcp import PolarsBCPIOManager, PolarsBCPResource

io_manager = PolarsBCPIOManager(
    resource=PolarsBCPResource(
        host="my_mssql_server",
        database="my_database",
        port="1433",
        username="username",
        password="password",
        query_props={
            "TrustServerCertificate": "yes",
        },
        # values reach bcp literally, with no shell: write {"-t": "\t"}, not {"-t": '"\t"'}
        bcp_arguments={"-u": "", "-b": "5000"},
        bcp_path="/opt/mssql-tools18/bin/bcp",
    )
)


@asset(
    metadata={
        "asset_schema": [
            {"name": "id", "type": "INT"},
            {"name": "datetime_column", "type": "DATETIME2"},
        ],
        "schema": "my_schema",
        "partition_expr": "datetime_column",
    },
    partitions_def=DailyPartitionsDefinition(start_date="2022-01-01", end_date="2022-01-03"),
)
def my_asset(context):
    return pl.DataFrame(
        {"id": [1, 2, 3], "datetime_column": ["2022-01-01", "2022-01-01", "2022-01-01"]}
    )


defs = Definitions(
    assets=[my_asset],
    resources={
        "io_manager": io_manager,
    },
)
