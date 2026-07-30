"""Tests for the Intercom LakeflowConnect connector.

Runs against the in-process source simulator described by
``source_simulator/specs/intercom/`` (``endpoints.yaml`` plus the
body-driven Search / companies handlers in ``handlers/search.py``).

The connector is a ``SupportsPartitionedStream`` implementation, so the
partition mixin is included alongside the base suite: ``contacts``,
``conversations``, ``conversation_parts``, ``tickets`` and
``activity_logs`` take the ``get_partitions`` / ``read_partition`` path,
everything else the single-driver ``read_table`` path.

Stand-in credentials below are values of the right shape; the simulator
never validates them. ``region`` selects the API host
(``https://api.intercom.io`` for ``us``), which is what the spec's
endpoint paths are matched against.
"""

from __future__ import annotations

from databricks.labs.community_connector.sources.intercom.intercom import (
    IntercomLakeflowConnect,
)
from tests.unit.sources.test_partition_suite import (
    SupportsPartitionedStreamTests,
)
from tests.unit.sources.test_suite import LakeflowConnectTests


class TestIntercomConnector(LakeflowConnectTests, SupportsPartitionedStreamTests):
    connector_class = IntercomLakeflowConnect
    simulator_source = "intercom"
    sample_records = 50

    replay_config = {
        "access_token": "simulator-fake-access-token",
        "region": "us",
    }

    # ------------------------------------------------------------------
    # Endpoints the generic suite cannot reach on its own.
    #
    # Both tests below run inside the class-scoped simulator patch, so they
    # hit the spec + corpus like every other test here.
    # ------------------------------------------------------------------

    def test_read_table_deletes_conversations(self):
        """``GET /conversations/deleted`` — the tombstone feed.

        The generic ``test_read_table_deletes`` only covers *non-partitioned*
        ``cdc_with_deletes`` tables, and ``conversations`` is partitioned, so
        it skips and this endpoint would otherwise never be exercised.
        """
        iterator, offset = self.connector.read_table_deletes("conversations", {}, {})
        tombstones = list(iterator)

        assert tombstones, "the deleted-conversations feed yielded no tombstones"
        for record in tombstones:
            # A tombstone carries only what drives the delete-merge: the
            # primary key plus a cursor.
            assert record.get("id"), f"tombstone missing primary key: {record}"
            assert record.get("updated_at") is not None

        # A second call inside the same trigger must report "nothing new" by
        # handing back the offset it was given — that equality is what
        # terminates Trigger.AvailableNow.
        again, again_offset = self.connector.read_table_deletes(
            "conversations", offset, {}
        )
        assert not list(again)
        assert again_offset == offset

    def test_read_companies_via_scroll(self):
        """``GET /companies/scroll`` — the opt-in Scroll API path.

        ``use_scroll`` is what workspaces above the List API's 10 000-company
        ceiling set. Nothing in the default table options turns it on, so the
        endpoint is unreachable without an explicit test.
        """
        opts = {"use_scroll": "true"}
        iterator, offset = self.connector.read_table("companies", {}, opts)
        companies = list(iterator)

        assert companies, "scroll returned no companies"
        assert all(c.get("id") for c in companies)

        # The offset is capped at the connector's init time even though the
        # corpus deliberately contains far-future ``updated_at`` rows.
        assert offset["cursor"] <= self.connector._init_ts
