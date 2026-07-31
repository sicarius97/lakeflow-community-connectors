"""Static schemas, metadata and endpoint wiring for the Intercom connector.

Everything in this module is derived from ``intercom_api_doc.md`` (which was
cross-checked against Intercom's official OpenAPI description for API version
``2.16``). Intercom exposes no dynamic schema-discovery endpoint for these
objects, so both the table list and the schemas are static.

Modelling conventions
---------------------
* All ``*_at`` fields are Unix epoch **seconds** (not millis) and are typed
  ``LongType`` — the raw integer is passed through unchanged and the pipeline
  performs any timestamp coercion.
* Intercom wraps embedded collections in a "list wrapper" object, e.g.
  ``{"type": "list", "data": [...]}`` or ``{"type": "tag.list",
  "tags": [...]}``. We model those as a ``StructType`` with the inner array
  rather than flattening them, so ``read_table`` can return the raw parsed
  JSON untouched (per the connector guidelines: no client-side reshaping).
  The name of the inner array differs per object and is documented at each
  use-site.
* ``custom_attributes`` / ``ticket_attributes`` / ``metadata`` have
  workspace-defined dynamic keys, so they are ``MapType(String, String)``.
  Every other nested object is an explicit ``StructType``.
* ``LongType`` is used for every integer to avoid 32-bit overflow.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

# --------------------------------------------------------------------------
# Connection / request constants
# --------------------------------------------------------------------------

#: Pinned Intercom API version. Sent on every request via ``Intercom-Version``.
#: Without it Intercom falls back to the version configured on the token,
#: which can silently change server-side and break field parsing.
DEFAULT_API_VERSION = "2.16"

#: Intercom tokens are region-scoped: calling the wrong host returns
#: 404/expired-token errors even with a valid token. The region cannot be
#: derived from the token, so the user must declare it.
REGION_BASE_URLS = {
    "us": "https://api.intercom.io",
    "eu": "https://api.eu.intercom.io",
    "au": "https://api.au.intercom.io",
}
DEFAULT_REGION = "us"

#: Documented cap for ``per_page`` across the List and Search APIs. Defaults
#: differ per endpoint (15/20/50), so the connector always sets it explicitly.
MAX_PER_PAGE = 150

#: ``POST /companies/list`` is the one endpoint that does **not** honour the
#: global 150 cap: anything above 60 is rejected with
#: ``400 parameter_invalid / "Per Page is too big"`` (confirmed live —
#: ``per_page=60`` succeeds, ``61`` fails). The connector clamps this
#: endpoint's page size separately so the workspace-wide ``per_page`` option
#: can still be 150 for everything else.
COMPANIES_LIST_MAX_PER_PAGE = 60

#: Hard stop on pagination loops. Guards against an API that keeps handing
#: back a next-cursor (or a stand-in that ignores our paging parameters).
DEFAULT_MAX_PAGES = 500

#: Partitioned-stream defaults. ``window_days`` sizes one partition and
#: ``max_partitions_per_batch`` bounds how much wall-clock time a single
#: micro-batch may cover (``window_days * max_partitions_per_batch``).
DEFAULT_WINDOW_DAYS = 7
DEFAULT_MAX_PARTITIONS_PER_BATCH = 16

#: Best-effort advisory batch size (see ``intercom.py`` for why window-drained
#: reads cannot truncate mid-window).
DEFAULT_MAX_RECORDS_PER_BATCH = 50_000

#: Lookback applied at read time only (never stored in the offset) so records
#: updated concurrently with a previous run are not missed.
DEFAULT_LOOKBACK_SECONDS = 60

# Retry policy. Intercom publishes X-RateLimit-* headers and returns 429 when
# a rolling 10-second window is exhausted.
RETRIABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
MAX_RETRIES = 5
INITIAL_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 60.0
REQUEST_TIMEOUT_SECONDS = 60

# --------------------------------------------------------------------------
# Table registry
# --------------------------------------------------------------------------

SUPPORTED_TABLES = (
    "contacts",
    "companies",
    "conversations",
    "conversation_parts",
    "admins",
    "teams",
    "tags",
    "segments",
    "articles",
    "help_center_collections",
    "data_attributes",
    "tickets",
    "ticket_types",
    "activity_logs",
)

#: Tables whose backing endpoint accepts a server-side ``updated_at`` /
#: ``created_at`` **range** filter. Only these can be split into parallel
#: time-window partitions; everything else falls back to the single-driver
#: ``read_table`` path (``is_partitioned`` returns False).
RANGE_QUERY_TABLES = frozenset(
    {
        "contacts",
        "conversations",
        "conversation_parts",
        "tickets",
        "activity_logs",
    }
)

#: Search API endpoints (POST with a structured filter body).
SEARCH_ENDPOINTS = {
    "contacts": ("/contacts/search", "data"),
    "conversations": ("/conversations/search", "conversations"),
    "tickets": ("/tickets/search", "tickets"),
}

#: Plain ``GET`` list endpoints: table -> (path, records_key).
#: ``pages`` is present on the cursor-paginated ones and absent on the small,
#: single-response ones (admins/teams/tags/segments/data_attributes/
#: ticket_types) — the connector treats "no pages.next" as "last page" in
#: both cases.
LIST_ENDPOINTS = {
    "admins": ("/admins", "admins"),
    "teams": ("/teams", "teams"),
    "tags": ("/tags", "data"),
    "segments": ("/segments", "segments"),
    "articles": ("/articles", "data"),
    "help_center_collections": ("/help_center/collections", "data"),
    "data_attributes": ("/data_attributes", "data"),
    "ticket_types": ("/ticket_types", "data"),
    "activity_logs": ("/admins/activity_logs", "activity_logs"),
}

COMPANIES_LIST_PATH = "/companies/list"
COMPANIES_SCROLL_PATH = "/companies/scroll"
CONVERSATION_DETAIL_PATH = "/conversations/{conversation_id}"
CONVERSATIONS_DELETED_PATH = "/conversations/deleted"

#: ``model`` values enumerated for ``GET /data_attributes``. ``conversation``
#: was removed from this endpoint and now returns HTTP 422.
DATA_ATTRIBUTE_MODELS = ("contact", "company")

TABLE_METADATA = {
    # Search API supports `updated_at >` with upsert semantics. No delete
    # feed exists for contacts (archived contacts silently disappear), so
    # plain `cdc` — reconcile removals with a periodic full refresh.
    "contacts": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    # No server-side updated_at filter on POST /companies/list — the cursor
    # is applied client-side over a full scan.
    "companies": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    # GET /conversations/deleted gives a real delete feed -> cdc_with_deletes.
    "conversations": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc_with_deletes",
    },
    # Parts are immutable and only reachable through their parent
    # conversation, so they are emitted append-only. `conversation_id` is
    # injected by the connector (parts carry no back-reference).
    "conversation_parts": {
        "primary_keys": ["conversation_id", "id"],
        "cursor_field": "created_at",
        "ingestion_type": "append",
    },
    "admins": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    "teams": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    # Tag objects carry no created_at/updated_at at all.
    "tags": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    # updated_at exists on the object but is not a request-side filter.
    "segments": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    # No `since` param, but the list is sorted updated_at DESC, which is
    # enough for client-side incremental with early page termination.
    "articles": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "help_center_collections": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    # Keyed on ``full_name``, not ``id``: Intercom returns **no id at all**
    # for its built-in (non-custom) attributes — only customer-defined CDAs
    # get one. Live validation against a real workspace returned 18 rows of
    # which every single one was standard, so a ``(model, id)`` key
    # collapsed all of them onto two tuples, ``(contact, null)`` and
    # ``(company, null)``, and a merge would have kept one row per model and
    # dropped the rest. ``full_name`` is present on both standard and custom
    # attributes and is unique within a model (it is the dotted path for
    # nested CDAs), so ``(model, full_name)`` is the key that actually
    # identifies a row.
    "data_attributes": {
        "primary_keys": ["model", "full_name"],
        "ingestion_type": "snapshot",
    },
    "tickets": {
        "primary_keys": ["id"],
        "cursor_field": "updated_at",
        "ingestion_type": "cdc",
    },
    "ticket_types": {"primary_keys": ["id"], "ingestion_type": "snapshot"},
    # created_at_after/created_at_before are true request-side filters and
    # activity entries are immutable.
    "activity_logs": {
        "primary_keys": ["id"],
        "cursor_field": "created_at",
        "ingestion_type": "append",
    },
}


# --------------------------------------------------------------------------
# Shared struct builders
# --------------------------------------------------------------------------


def _reference() -> StructType:
    """The ubiquitous ``{"type": ..., "id": ..., "url": ...}`` pointer."""
    return StructType(
        [
            StructField("type", StringType()),
            StructField("id", StringType()),
            StructField("url", StringType()),
        ]
    )


def _list_wrapper(records_key: str, item: StructType) -> StructType:
    """Model Intercom's embedded-collection envelope without flattening it.

    ``records_key`` is the name of the inner array, which varies by object
    (``data`` for contact sub-resources, ``tags``/``contacts``/``teammates``
    for conversation sub-resources, ...).
    """
    return StructType(
        [
            StructField("type", StringType()),
            StructField(records_key, ArrayType(item)),
            StructField("total_count", LongType()),
            StructField("has_more", BooleanType()),
            StructField("url", StringType()),
        ]
    )


def _attachment() -> StructType:
    return StructType(
        [
            StructField("type", StringType()),
            StructField("name", StringType()),
            StructField("url", StringType()),
            StructField("content_type", StringType()),
            StructField("filesize", LongType()),
            StructField("width", LongType()),
            StructField("height", LongType()),
        ]
    )


def _author() -> StructType:
    return StructType(
        [
            StructField("type", StringType()),
            StructField("id", StringType()),
            StructField("name", StringType()),
            StructField("email", StringType()),
        ]
    )


def _tag_reference() -> StructType:
    return StructType(
        [
            StructField("type", StringType()),
            StructField("id", StringType()),
            StructField("name", StringType()),
            StructField("applied_at", LongType()),
            StructField("applied_by", _reference()),
        ]
    )


def _translated_content() -> MapType:
    """Per-locale content map (multilingual help centers only).

    Keys are locale codes (``en``, ``fr``, ...) so this is a map; the value
    is a well-known object, so the value type stays an explicit struct.
    """
    return MapType(
        StringType(),
        StructType(
            [
                StructField("type", StringType()),
                StructField("title", StringType()),
                StructField("description", StringType()),
                StructField("body", StringType()),
                StructField("author_id", LongType()),
                StructField("state", StringType()),
                StructField("created_at", LongType()),
                StructField("updated_at", LongType()),
                StructField("url", StringType()),
            ]
        ),
    )


def _ticket_part() -> StructType:
    """Ticket parts, nested inside a ticket (analogous to conversation parts)."""
    return StructType(
        [
            StructField("type", StringType()),
            StructField("id", StringType()),
            StructField("part_type", StringType()),
            StructField("body", StringType()),
            StructField("previous_ticket_state", StringType()),
            StructField("ticket_state", StringType()),
            StructField("created_at", LongType()),
            StructField("updated_at", LongType()),
            StructField("notified_at", LongType()),
            StructField("assigned_to", _reference()),
            StructField("author", _author()),
            StructField("attachments", ArrayType(_attachment())),
            StructField("external_id", StringType()),
            StructField("redacted", BooleanType()),
        ]
    )


def _ticket_type_attribute() -> StructType:
    return StructType(
        [
            StructField("type", StringType()),
            StructField("id", StringType()),
            StructField("workspace_id", StringType()),
            StructField("name", StringType()),
            StructField("description", StringType()),
            StructField("data_type", StringType()),
            StructField("input_options", MapType(StringType(), StringType())),
            StructField("order", LongType()),
            StructField("required_to_create", BooleanType()),
            StructField("required_to_create_for_contacts", BooleanType()),
            StructField("visible_on_create", BooleanType()),
            StructField("visible_to_contacts", BooleanType()),
            StructField("default", BooleanType()),
            StructField("ticket_type_id", LongType()),
            StructField("archived", BooleanType()),
            StructField("created_at", LongType()),
            StructField("updated_at", LongType()),
        ]
    )


def _ticket_state() -> StructType:
    return StructType(
        [
            StructField("type", StringType()),
            StructField("id", StringType()),
            StructField("category", StringType()),
            StructField("internal_label", StringType()),
            StructField("external_label", StringType()),
            StructField("archived", BooleanType()),
        ]
    )


def _linked_object() -> StructType:
    return StructType(
        [
            StructField("type", StringType()),
            StructField("id", StringType()),
            StructField("category", StringType()),
        ]
    )


# --------------------------------------------------------------------------
# Table schemas
# --------------------------------------------------------------------------

_CONTACTS_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("external_id", StringType()),
        StructField("workspace_id", StringType()),
        StructField("role", StringType()),
        StructField("email", StringType()),
        StructField("email_domain", StringType()),
        StructField("phone", StringType()),
        StructField("name", StringType()),
        StructField("owner_id", StringType()),
        StructField("has_hard_bounced", BooleanType()),
        StructField("marked_email_as_spam", BooleanType()),
        StructField("unsubscribed_from_emails", BooleanType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
        StructField("signed_up_at", LongType()),
        StructField("last_seen_at", LongType()),
        StructField("last_replied_at", LongType()),
        StructField("last_contacted_at", LongType()),
        StructField("last_email_opened_at", LongType()),
        StructField("last_email_clicked_at", LongType()),
        StructField("language_override", StringType()),
        StructField("browser", StringType()),
        StructField("browser_version", StringType()),
        StructField("browser_language", StringType()),
        StructField("os", StringType()),
        StructField("android_app_name", StringType()),
        StructField("android_app_version", StringType()),
        StructField("android_device", StringType()),
        StructField("android_os_version", StringType()),
        StructField("android_sdk_version", StringType()),
        StructField("android_last_seen_at", LongType()),
        StructField("ios_app_name", StringType()),
        StructField("ios_app_version", StringType()),
        StructField("ios_device", StringType()),
        StructField("ios_os_version", StringType()),
        StructField("ios_sdk_version", StringType()),
        StructField("ios_last_seen_at", LongType()),
        StructField("custom_attributes", MapType(StringType(), StringType())),
        StructField(
            "avatar",
            StructType(
                [
                    StructField("type", StringType()),
                    StructField("image_url", StringType()),
                ]
            ),
        ),
        # Contact sub-resources use the generic ``data`` array name.
        StructField("tags", _list_wrapper("data", _reference())),
        StructField("notes", _list_wrapper("data", _reference())),
        StructField("companies", _list_wrapper("data", _reference())),
        StructField(
            "location",
            StructType(
                [
                    StructField("type", StringType()),
                    StructField("country", StringType()),
                    StructField("region", StringType()),
                    StructField("city", StringType()),
                    StructField("country_code", StringType()),
                    StructField("continent_code", StringType()),
                ]
            ),
        ),
        StructField(
            "social_profiles",
            _list_wrapper(
                "data",
                StructType(
                    [
                        StructField("type", StringType()),
                        StructField("name", StringType()),
                        StructField("url", StringType()),
                    ]
                ),
            ),
        ),
        # Only populated when include_merge_history=true is requested.
        StructField(
            "merge_history",
            ArrayType(
                StructType(
                    [
                        StructField("id", StringType()),
                        StructField("created_at", LongType()),
                    ]
                )
            ),
        ),
    ]
)

_COMPANIES_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("company_id", StringType()),
        StructField("name", StringType()),
        StructField("app_id", StringType()),
        StructField(
            "plan",
            StructType(
                [
                    StructField("type", StringType()),
                    StructField("id", StringType()),
                    StructField("name", StringType()),
                ]
            ),
        ),
        StructField("remote_created_at", LongType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
        StructField("last_request_at", LongType()),
        StructField("size", LongType()),
        StructField("website", StringType()),
        StructField("industry", StringType()),
        StructField("monthly_spend", LongType()),
        StructField("session_count", LongType()),
        StructField("user_count", LongType()),
        StructField("custom_attributes", MapType(StringType(), StringType())),
        StructField("tags", _list_wrapper("tags", _tag_reference())),
        StructField("segments", _list_wrapper("segments", _reference())),
        StructField("notes", _list_wrapper("notes", _reference())),
    ]
)

_CONVERSATION_STATISTICS = StructType(
    [
        StructField("type", StringType()),
        StructField("time_to_assignment", LongType()),
        StructField("time_to_admin_reply", LongType()),
        StructField("time_to_first_close", LongType()),
        StructField("time_to_last_close", LongType()),
        StructField("median_time_to_reply", LongType()),
        StructField("first_contact_reply_at", LongType()),
        StructField("first_assignment_at", LongType()),
        StructField("first_admin_reply_at", LongType()),
        StructField("first_close_at", LongType()),
        StructField("last_assignment_at", LongType()),
        StructField("last_assignment_admin_reply_at", LongType()),
        StructField("last_contact_reply_at", LongType()),
        StructField("last_admin_reply_at", LongType()),
        StructField("last_close_at", LongType()),
        StructField("last_closed_by_id", StringType()),
        StructField("count_reopens", LongType()),
        StructField("count_assignments", LongType()),
        StructField("count_conversation_parts", LongType()),
    ]
)

_CONVERSATION_SOURCE = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("delivered_as", StringType()),
        StructField("subject", StringType()),
        StructField("body", StringType()),
        StructField("author", _author()),
        StructField("attachments", ArrayType(_attachment())),
        StructField("url", StringType()),
        StructField("redacted", BooleanType()),
    ]
)

# The company sub-object embedded on a conversation is a subset of the
# standalone companies schema; kept explicit so the two can drift safely.
_CONVERSATION_COMPANY = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("company_id", StringType()),
        StructField("name", StringType()),
    ]
)

_CONVERSATIONS_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("title", StringType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
        StructField("waiting_since", LongType()),
        StructField("snoozed_until", LongType()),
        StructField("open", BooleanType()),
        StructField("state", StringType()),
        StructField("read", BooleanType()),
        StructField("priority", StringType()),
        StructField("admin_assignee_id", LongType()),
        StructField("team_assignee_id", LongType()),
        StructField("company", _CONVERSATION_COMPANY),
        StructField("tags", _list_wrapper("tags", _tag_reference())),
        StructField(
            "conversation_rating",
            StructType(
                [
                    StructField("rating", LongType()),
                    StructField("remark", StringType()),
                    StructField("created_at", LongType()),
                    StructField("contact", _reference()),
                    StructField("teammate", _reference()),
                ]
            ),
        ),
        StructField("source", _CONVERSATION_SOURCE),
        StructField("contacts", _list_wrapper("contacts", _reference())),
        StructField("teammates", _list_wrapper("teammates", _reference())),
        StructField("custom_attributes", MapType(StringType(), StringType())),
        StructField(
            "first_contact_reply",
            StructType(
                [
                    StructField("created_at", LongType()),
                    StructField("type", StringType()),
                    StructField("url", StringType()),
                ]
            ),
        ),
        StructField(
            "sla_applied",
            StructType(
                [
                    StructField("type", StringType()),
                    StructField("sla_name", StringType()),
                    StructField("sla_status", StringType()),
                ]
            ),
        ),
        StructField("statistics", _CONVERSATION_STATISTICS),
        StructField("linked_objects", _list_wrapper("data", _linked_object())),
        StructField("ai_agent_participated", BooleanType()),
        StructField(
            "ai_agent",
            StructType(
                [
                    StructField("source_type", StringType()),
                    StructField("source_title", StringType()),
                    StructField("last_answer_type", StringType()),
                    StructField("resolution_state", StringType()),
                    StructField("rating", LongType()),
                    StructField("rating_remark", StringType()),
                ]
            ),
        ),
        StructField("sales_agent_participated", BooleanType()),
        StructField(
            "sales_agent",
            StructType(
                [
                    StructField("source_type", StringType()),
                    StructField("source_title", StringType()),
                    StructField("last_answer_type", StringType()),
                ]
            ),
        ),
        StructField(
            "channel",
            StructType(
                [
                    StructField("initiated_via", StringType()),
                    StructField("current", StringType()),
                ]
            ),
        ),
        StructField(
            "external_references",
            ArrayType(
                StructType(
                    [
                        StructField("type", StringType()),
                        StructField("external_id", StringType()),
                    ]
                )
            ),
        ),
        # Only returned with include_monitors / include_scorecards.
        StructField(
            "monitor_evaluations",
            ArrayType(
                StructType(
                    [
                        StructField("id", StringType()),
                        StructField("monitor_id", StringType()),
                        StructField("result", StringType()),
                    ]
                )
            ),
        ),
        StructField(
            "scorecards",
            ArrayType(
                StructType(
                    [
                        StructField("id", StringType()),
                        StructField("name", StringType()),
                        StructField("score", DoubleType()),
                    ]
                )
            ),
        ),
    ]
)

_CONVERSATION_PARTS_SCHEMA = StructType(
    [
        # Injected by the connector while flattening — parts carry no
        # back-reference to their parent conversation.
        StructField("conversation_id", StringType()),
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("part_type", StringType()),
        StructField("body", StringType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
        StructField("notified_at", LongType()),
        StructField("assigned_to", _reference()),
        StructField("author", _author()),
        StructField("attachments", ArrayType(_attachment())),
        StructField("external_id", StringType()),
        StructField("redacted", BooleanType()),
        StructField(
            "email_message_metadata",
            StructType(
                [
                    StructField("message_id", StringType()),
                    StructField("subject", StringType()),
                ]
            ),
        ),
        # Free-form, part-type specific.
        StructField("metadata", MapType(StringType(), StringType())),
        StructField("state", StringType()),
        StructField(
            "tags",
            ArrayType(
                StructType(
                    [
                        StructField("type", StringType()),
                        StructField("id", StringType()),
                        StructField("name", StringType()),
                    ]
                )
            ),
        ),
        StructField("event_details", MapType(StringType(), StringType())),
        StructField("app_package_code", StringType()),
    ]
)

_ADMINS_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("name", StringType()),
        StructField("email", StringType()),
        StructField("job_title", StringType()),
        StructField("away_mode_enabled", BooleanType()),
        StructField("away_mode_reassign", BooleanType()),
        StructField("away_status_reason_id", LongType()),
        StructField("has_inbox_seat", BooleanType()),
        StructField("team_ids", ArrayType(LongType())),
        # Only populated when display_avatar=true.
        StructField("avatar", StringType()),
        StructField(
            "team_priority_level",
            StructType(
                [
                    StructField("primary_team_ids", ArrayType(LongType())),
                    StructField("secondary_team_ids", ArrayType(LongType())),
                ]
            ),
        ),
        StructField(
            "role",
            StructType(
                [
                    StructField("id", StringType()),
                    StructField("name", StringType()),
                    StructField("description", StringType()),
                ]
            ),
        ),
    ]
)

_TEAMS_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("name", StringType()),
        StructField("admin_ids", ArrayType(LongType())),
        StructField(
            "admin_priority_level",
            StructType(
                [
                    StructField("primary_admin_ids", ArrayType(LongType())),
                    StructField("secondary_admin_ids", ArrayType(LongType())),
                ]
            ),
        ),
        StructField("assignment_limit", LongType()),
        StructField("distribution_method", StringType()),
    ]
)

_TAGS_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("name", StringType()),
        # Present only when the tag is returned by a tagging operation.
        StructField("applied_at", LongType()),
        StructField("applied_by", _reference()),
    ]
)

_SEGMENTS_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("name", StringType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
        StructField("person_type", StringType()),
        # Only present with include_count=true.
        StructField("count", LongType()),
    ]
)

_ARTICLES_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("workspace_id", StringType()),
        StructField("title", StringType()),
        StructField("description", StringType()),
        StructField("body", StringType()),
        StructField("body_markdown", StringType()),
        StructField("author_id", LongType()),
        StructField("state", StringType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
        StructField("has_unpublished_changes", BooleanType()),
        StructField("draft_updated_at", LongType()),
        StructField("url", StringType()),
        StructField("parent_id", LongType()),
        StructField("parent_ids", ArrayType(LongType())),
        StructField("parent_type", StringType()),
        StructField("ai_chatbot_availability", BooleanType()),
        StructField("ai_copilot_availability", BooleanType()),
        StructField("ai_sales_agent_availability", BooleanType()),
        StructField("created_by_id", LongType()),
        StructField("updated_by_id", LongType()),
        StructField("exclude_from_article_suggestions", BooleanType()),
        StructField("help_center_audience", StringType()),
        StructField("scheduled_publish_at", LongType()),
        StructField("scheduled_unpublish_at", LongType()),
        StructField("default_locale", StringType()),
        StructField("translated_content", _translated_content()),
        StructField("tags", _list_wrapper("data", _reference())),
        StructField(
            "statistics",
            StructType(
                [
                    StructField("type", StringType()),
                    StructField("views", LongType()),
                    StructField("conversions", LongType()),
                    StructField("reactions", LongType()),
                    StructField("happy_reaction_percentage", DoubleType()),
                    StructField("neutral_reaction_percentage", DoubleType()),
                    StructField("sad_reaction_percentage", DoubleType()),
                ]
            ),
        ),
    ]
)

_HELP_CENTER_COLLECTIONS_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("workspace_id", StringType()),
        StructField("name", StringType()),
        StructField("description", StringType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
        StructField("url", StringType()),
        StructField("icon", StringType()),
        StructField("order", LongType()),
        StructField("default_locale", StringType()),
        StructField("translated_content", _translated_content()),
        # Null for a top-level collection; self-referential otherwise.
        StructField("parent_id", StringType()),
        StructField("help_center_id", LongType()),
    ]
)

_DATA_ATTRIBUTES_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        # Only populated for custom attributes (CDAs) — standard attributes
        # carry no id, which is why it is not part of the primary key.
        StructField("id", LongType()),
        # Injected/normalised by the connector from the request's `model`
        # parameter so the composite (model, full_name) key is well-defined.
        StructField("model", StringType()),
        StructField("name", StringType()),
        StructField("full_name", StringType()),
        StructField("label", StringType()),
        StructField("description", StringType()),
        StructField("data_type", StringType()),
        StructField("options", ArrayType(StringType())),
        StructField("api_writable", BooleanType()),
        StructField("messenger_writable", BooleanType()),
        StructField("ui_writable", BooleanType()),
        StructField("custom", BooleanType()),
        StructField("archived", BooleanType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
        StructField("admin_id", StringType()),
    ]
)

_TICKETS_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        # Human-facing id shown in the Inbox — NOT usable for API lookups.
        StructField("ticket_id", StringType()),
        StructField("category", StringType()),
        StructField("ticket_attributes", MapType(StringType(), StringType())),
        StructField("ticket_state", _ticket_state()),
        StructField(
            "ticket_type",
            StructType(
                [
                    StructField("type", StringType()),
                    StructField("id", StringType()),
                    StructField("name", StringType()),
                    StructField("description", StringType()),
                    StructField("icon", StringType()),
                    StructField("category", StringType()),
                    StructField("workspace_id", StringType()),
                    StructField("archived", BooleanType()),
                ]
            ),
        ),
        StructField("contacts", _list_wrapper("contacts", _reference())),
        StructField("admin_assignee_id", LongType()),
        StructField("team_assignee_id", LongType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
        StructField("open", BooleanType()),
        StructField("snoozed_until", LongType()),
        StructField("linked_objects", _list_wrapper("data", _linked_object())),
        StructField("ticket_parts", _list_wrapper("ticket_parts", _ticket_part())),
        StructField("is_shared", BooleanType()),
        StructField("previous_ticket_state_id", StringType()),
    ]
)

_TICKET_TYPES_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField("category", StringType()),
        StructField("name", StringType()),
        StructField("description", StringType()),
        StructField("icon", StringType()),
        StructField("workspace_id", StringType()),
        StructField(
            "ticket_type_attributes",
            _list_wrapper("ticket_type_attributes", _ticket_type_attribute()),
        ),
        StructField("ticket_states", _list_wrapper("ticket_states", _ticket_state())),
        StructField("archived", BooleanType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
    ]
)

_ACTIVITY_LOGS_SCHEMA = StructType(
    [
        StructField("type", StringType()),
        StructField("id", StringType()),
        StructField(
            "performed_by",
            StructType(
                [
                    StructField("type", StringType()),
                    StructField("id", StringType()),
                    StructField("email", StringType()),
                    StructField("ip", StringType()),
                ]
            ),
        ),
        # Shape varies per activity_type — intentionally a string map.
        StructField("metadata", MapType(StringType(), StringType())),
        StructField("created_at", LongType()),
        StructField("activity_type", StringType()),
        StructField("activity_description", StringType()),
    ]
)


TABLE_SCHEMAS = {
    "contacts": _CONTACTS_SCHEMA,
    "companies": _COMPANIES_SCHEMA,
    "conversations": _CONVERSATIONS_SCHEMA,
    "conversation_parts": _CONVERSATION_PARTS_SCHEMA,
    "admins": _ADMINS_SCHEMA,
    "teams": _TEAMS_SCHEMA,
    "tags": _TAGS_SCHEMA,
    "segments": _SEGMENTS_SCHEMA,
    "articles": _ARTICLES_SCHEMA,
    "help_center_collections": _HELP_CENTER_COLLECTIONS_SCHEMA,
    "data_attributes": _DATA_ATTRIBUTES_SCHEMA,
    "tickets": _TICKETS_SCHEMA,
    "ticket_types": _TICKET_TYPES_SCHEMA,
    "activity_logs": _ACTIVITY_LOGS_SCHEMA,
}
