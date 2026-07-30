"""Intercom source connector."""

from databricks.labs.community_connector.sources.intercom.intercom import (
    IntercomLakeflowConnect,
)


from databricks.labs.community_connector.sparkpds import LakeflowSource


class IntercomDataSource(LakeflowSource):
    _lakeflow_connect_cls = IntercomLakeflowConnect
    # Override the Spark format name with the source name once this no
    # longer relies on UC connection-option injection. Kept as the default
    # "lakeflow_connect" for now so existing pipelines keep working.
    # _format_name = "intercom"


__all__ = ["IntercomLakeflowConnect",
    "IntercomDataSource",
]
