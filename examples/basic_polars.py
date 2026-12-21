import polars as pl
from dagster import Definitions, asset

from dagster_mssql_bcp import PolarsBCPIOManager, PolarsBCPResource

io_manager = PolarsBCPIOManager(
    resource=PolarsBCPResource(
        host="my_mssql_server",
        database="my_database",
        port='1433',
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
        ],
        "schema": "my_schema",
    }
)
def my_asset(context):
    return pl.DataFrame({"id": [1, 2, 3]})


defs = Definitions(
    assets=[my_asset],
    resources={
        "io_manager": io_manager,
    },
)
