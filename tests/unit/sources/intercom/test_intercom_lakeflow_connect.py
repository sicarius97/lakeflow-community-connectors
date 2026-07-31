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

    # Keep 10 records per recorded response instead of the default 5. Costs
    # nothing at record time (same requests, less truncation) and matters
    # here because Intercom's optional fields are sparse: several columns
    # (custom ``data_attributes``, scheduled ``articles``, teams with an
    # assignment limit) only appear on a minority of rows, and a 5-record
    # sample missed them all.
    record_replay_sample_size = 10

    replay_config = {
        "access_token": "simulator-fake-access-token",
        "region": "us",
    }

    # Columns the live workspace never populates, so no honest corpus record
    # can exercise them. Every entry below was checked against the recorded
    # cassette rather than assumed — see the record-mode validation report in
    # ``cassettes/TestIntercomConnector.json.validation.json``. Inventing
    # values for these would make the simulator claim coverage the API does
    # not actually provide.
    allow_null_columns = {
        "contacts": {
            # Returned as explicit ``null`` on every live contact: this
            # workspace assigns no contact owners and overrides no languages.
            "owner_id",
            "last_email_clicked_at",
            "language_override",
            # Mobile-SDK attributes. Only ever populated for contacts created
            # by the iOS/Android SDKs; this workspace is web + email only.
            "android_app_name",
            "android_app_version",
            "android_device",
            "android_os_version",
            "android_sdk_version",
            "android_last_seen_at",
            "ios_app_name",
            "ios_app_version",
            "ios_device",
            "ios_os_version",
            "ios_sdk_version",
            "ios_last_seen_at",
            # Live returns ``{}`` (no avatar uploaded), which the connector
            # normalises to None because Spark rejects an empty struct.
            "avatar",
            # Absent from the payload entirely — Intercom only includes it
            # when the request sets ``include_merge_history=true``, which the
            # connector does not.
            "merge_history",
        },
        "companies": {
            # Live returns ``plan: {}`` for every company on this workspace
            # (no plans configured); normalised to None for the same
            # empty-struct reason as ``contacts.avatar``.
            "plan",
            # Optional company attributes Intercom omits from the payload
            # when unset — none are filled in on this workspace.
            "remote_created_at",
            "size",
            "website",
            "industry",
        },
        "conversations": {
            # Explicit ``null`` on every live conversation: none is snoozed,
            # none was rated, and no SLA is attached to this inbox.
            "snoozed_until",
            "conversation_rating",
            "sla_applied",
            # Fin / AI-agent and sales-agent participation. Present in the
            # payload but null — neither product is in use here.
            "ai_agent",
            "sales_agent",
            # Absent from the payload entirely: both are newer
            # quality-monitoring surfaces the search endpoint does not
            # return.
            "monitor_evaluations",
            "scorecards",
        },
        "admins": {
            # Absent: no teammate has a custom away reason set, and
            # ``avatar`` is only included when the request passes
            # ``display_avatar=true``, which the connector does not send.
            "away_status_reason_id",
            "avatar",
        },
        "conversation_parts": {
            # Null on all 72 parts pulled live. Both are integration-only:
            # ``external_id`` is set by whoever created the part through the
            # API, ``app_package_code`` only by parts a Messenger app wrote.
            "external_id",
            "app_package_code",
        },
        "tickets": {
            # Absent unless the ticket is currently snoozed; none were.
            "snoozed_until",
        },
        "teams": {
            # Omitted unless the team has been given an explicit assignment
            # limit or a priority ordering over its admins.
            "admin_priority_level",
            "assignment_limit",
        },
        "tags": {
            # These describe *an application of* a tag and are only returned
            # on tags nested inside a contact / conversation payload.
            # ``GET /tags`` lists tag definitions, which have neither.
            "applied_at",
            "applied_by",
        },
        "segments": {
            # Only returned when the request sets ``include_count=true``,
            # which the connector does not send.
            "count",
        },
        "articles": {
            # Publishing-workflow fields, null on every live article: none is
            # scheduled, none has an unpublished draft.
            "draft_updated_at",
            "scheduled_publish_at",
            "scheduled_unpublish_at",
            # Absent — every article sits at the top level of its help
            # center rather than under a parent collection.
            "parent_id",
            "parent_type",
            # Multilingual help-center fields; this help center is
            # single-locale so Intercom omits them.
            "default_locale",
            "translated_content",
            # Only returned by the Articles *detail* endpoint, never by the
            # list endpoint the connector pages through.
            "statistics",
        },
        "help_center_collections": {
            # Same single-locale help center as ``articles`` above.
            "default_locale",
            "translated_content",
        },
        "data_attributes": {
            # Every attribute this workspace returns is one of Intercom's
            # built-ins, and built-ins carry none of the custom-attribute
            # bookkeeping — hence also why ``full_name`` rather than ``id``
            # is the primary key (see TABLE_METADATA).
            "id",
            "options",
            "created_at",
            "updated_at",
            "admin_id",
        },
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
        # Use the table's configured options so a record-mode run against a
        # real workspace stays inside the same ``max_pages`` budget as every
        # other read here.
        opts = self._opts("conversations")
        iterator, offset = self.connector.read_table_deletes(
            "conversations", {}, opts
        )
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
            "conversations", offset, opts
        )
        assert not list(again)
        assert again_offset == offset

    def test_read_companies_via_scroll(self):
        """``GET /companies/scroll`` — the opt-in Scroll API path.

        ``use_scroll`` is what workspaces above the List API's 10 000-company
        ceiling set. Nothing in the default table options turns it on, so the
        endpoint is unreachable without an explicit test.
        """
        opts = {**self._opts("companies"), "use_scroll": "true"}
        iterator, offset = self.connector.read_table("companies", {}, opts)
        companies = list(iterator)

        assert companies, "scroll returned no companies"
        assert all(c.get("id") for c in companies)

        # The offset is capped at the connector's init time even though the
        # corpus deliberately contains far-future ``updated_at`` rows.
        assert offset["cursor"] <= self.connector._init_ts
