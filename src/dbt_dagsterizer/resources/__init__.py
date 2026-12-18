from .dbt import make_dbt_resource
from .mssql import make_mssql_resource
from .ssrs_agent import make_ssrs_agent_resource
from .starrocks import make_starrocks_resource

# Keys Dagster resolves for assets via ``required_resource_keys``.  Keep in sync
# with :func:`get_resources` below (asserted in tests/test_python_jobs.py).
RESOURCE_KEYS: tuple[str, ...] = ("dbt", "starrocks", "mssql", "ssrs_agent")


def get_resources():
    from ..dbt.destinations import get_destination_catalog, is_destination_routing_enabled

    resources = {
        "dbt": make_dbt_resource(),
        "starrocks": make_starrocks_resource(),
        "mssql": make_mssql_resource(),
        "ssrs_agent": make_ssrs_agent_resource(),
    }
    if is_destination_routing_enabled() and "mssql" in get_destination_catalog().bindings:
        resources["dbt_mssql"] = make_dbt_resource(destination="mssql")
    return resources
