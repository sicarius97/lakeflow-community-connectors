"""Intercom REST API connector (read-only).

Implements ``LakeflowConnect`` plus ``SupportsPartitionedStream``.

Why partitioned?
    Four of Intercom's read surfaces accept a true server-side **range**
    filter and are therefore split into parallel time-window partitions:

    * ``POST /contacts/search``      — ``updated_at`` ``>`` / ``<``
    * ``POST /conversations/search`` — ``updated_at`` ``>`` / ``<``
    * ``POST /tickets/search``       — ``updated_at`` ``>`` / ``<``
    * ``GET  /admins/activity_logs`` — ``created_at_after`` / ``created_at_before``

    ``conversation_parts`` rides on the conversations window (it is only
    reachable by re-fetching each conversation's detail payload), so it is
    partitioned the same way.

    Every other table either has no request-side filter at all
    (``admins``/``teams``/``tags``/``segments``/``data_attributes``/
    ``ticket_types`` — small, admin-curated sets) or only supports
    client-side incremental filtering (``companies``, ``articles``,
    ``help_center_collections``). Splitting those into windows would make
    each executor full-scan the whole collection, multiplying total work by
    the partition count for no benefit, so ``is_partitioned`` returns False
    for them and they use the single-driver ``read_table`` path.

Termination (Trigger.AvailableNow)
    ``self._init_ts`` is stamped at construction. ``latest_offset`` never
    returns a cursor beyond it, so once a stream drains up to ``_init_ts``
    the offset stops advancing and the trigger terminates. Data written
    after that point is picked up by the next trigger, which builds a fresh
    connector with a newer ``_init_ts``. The single-driver paths apply the
    same rule by short-circuiting when ``start_offset["cursor"] >=
    _init_ts``.

Known API quirks honoured here (all documented in ``intercom_api_doc.md``)
    * Tokens are **region-scoped** — ``region`` (us/eu/au) selects the host.
    * ``Intercom-Version`` must be pinned or the response shape can change
      server-side without warning.
    * There is no ``GET /tickets``; tickets are enumerated through
      ``POST /tickets/search``.
    * Contacts Search evaluates timestamp filters at **UTC calendar-day**
      granularity, so contact windows are padded by one day on each side
      (harmless: contacts are ``cdc`` and dedupe on upsert).
    * ``conversation_parts`` are capped at the 500 most recent parts per
      conversation by the API — older parts are unreachable.
    * Companies have no server-side ``updated_at`` filter; the cursor is
      applied client-side over a full scan (matching Airbyte's behaviour).
"""

import logging
import math
import time
from datetime import datetime, timezone
from typing import Any, Iterator, Sequence

import requests
from pyspark.sql.types import ArrayType, StructType

from databricks.labs.community_connector.interface import (
    LakeflowConnect,
    SupportsPartitionedStream,
)
from databricks.labs.community_connector.sources.intercom.intercom_schemas import (
    COMPANIES_LIST_MAX_PER_PAGE,
    COMPANIES_LIST_PATH,
    COMPANIES_SCROLL_PATH,
    CONVERSATION_DETAIL_PATH,
    CONVERSATIONS_DELETED_PATH,
    DATA_ATTRIBUTE_MODELS,
    DEFAULT_API_VERSION,
    DEFAULT_LOOKBACK_SECONDS,
    DEFAULT_MAX_PAGES,
    DEFAULT_MAX_PARTITIONS_PER_BATCH,
    DEFAULT_MAX_RECORDS_PER_BATCH,
    DEFAULT_REGION,
    DEFAULT_WINDOW_DAYS,
    INITIAL_BACKOFF_SECONDS,
    LIST_ENDPOINTS,
    MAX_BACKOFF_SECONDS,
    MAX_PER_PAGE,
    MAX_RETRIES,
    RANGE_QUERY_TABLES,
    REGION_BASE_URLS,
    REQUEST_TIMEOUT_SECONDS,
    RETRIABLE_STATUS_CODES,
    SEARCH_ENDPOINTS,
    SUPPORTED_TABLES,
    TABLE_METADATA,
    TABLE_SCHEMAS,
)

_LOG = logging.getLogger(__name__)

_SECONDS_PER_DAY = 86_400

# Tables read with a client-side cursor over a descending-sorted list.
_DESC_SORTED_TABLES = frozenset({"articles", "help_center_collections"})

# Tables with no cursor at all — always fully re-read.
_SNAPSHOT_TABLES = frozenset(
    {"admins", "teams", "tags", "segments", "data_attributes", "ticket_types"}
)


def _null_empty_structs(value: Any, data_type: Any) -> Any:
    """Rewrite ``{}`` to ``None`` wherever the schema declares a struct.

    Intercom returns an **empty object** rather than ``null`` for an unset
    nested field — a live ``GET /admins`` yields
    ``"team_priority_level": {}`` for any admin with no team priorities, and
    the same pattern shows up on conversation sub-objects. Spark's
    Python -> Arrow conversion rejects that: ``parse_value`` raises "field in
    StructType cannot be an empty dict. Please assign None as the default
    value instead." So the emptiness has to be normalised before the record
    leaves the connector, or the table fails to write.

    Only positions the schema types as a struct (directly, or as the element
    type of an array) are touched. Keys the schema does not declare are
    passed through untouched, and ``MapType`` columns such as
    ``custom_attributes`` keep their empty dicts — an empty map is valid.
    """
    if isinstance(data_type, StructType):
        if not isinstance(value, dict):
            return value
        if not value:
            return None
        cleaned = dict(value)
        for field in data_type.fields:
            if field.name in cleaned:
                cleaned[field.name] = _null_empty_structs(
                    cleaned[field.name], field.dataType
                )
        return cleaned
    if isinstance(data_type, ArrayType):
        if not isinstance(value, list):
            return value
        return [_null_empty_structs(item, data_type.elementType) for item in value]
    return value


class IntercomLakeflowConnect(LakeflowConnect, SupportsPartitionedStream):
    """LakeflowConnect implementation for the Intercom REST API (v2.16)."""

    def __init__(self, options: dict[str, str]) -> None:
        """Initialize the connector.

        Connection options:
            access_token: Intercom access token (Developer Hub app token or
                a personal access token). Sent as ``Authorization: Bearer``.
                ``token`` / ``api_token`` are accepted as aliases.
            region: ``us`` (default), ``eu`` or ``au``. Intercom tokens are
                region-scoped and the region cannot be inferred from the
                token, so it must be declared.
            base_url: full API host override (takes precedence over
                ``region``), e.g. ``https://api.eu.intercom.io``.
            api_version: value for the ``Intercom-Version`` header
                (default ``2.16``).
            per_page: page size for list/search calls (default and max 150).
        """
        super().__init__(options)

        token = (
            options.get("access_token")
            or options.get("token")
            or options.get("api_token")
        )
        if not token:
            raise ValueError(
                "Intercom connector requires 'access_token' (Intercom access "
                "token or personal access token)"
            )
        self._token = token

        base_url = options.get("base_url")
        if base_url:
            self.base_url = base_url.rstrip("/")
            self.region = options.get("region") or DEFAULT_REGION
        else:
            region = (options.get("region") or DEFAULT_REGION).strip().lower()
            if region not in REGION_BASE_URLS:
                raise ValueError(
                    f"Unknown Intercom region {region!r}; "
                    f"expected one of {sorted(REGION_BASE_URLS)}"
                )
            self.region = region
            self.base_url = REGION_BASE_URLS[region]

        self.api_version = options.get("api_version") or DEFAULT_API_VERSION
        self._per_page = self._parse_int(
            options.get("per_page"), MAX_PER_PAGE, minimum=1, maximum=MAX_PER_PAGE
        )

        # Init-time upper bound for every cursor. See module docstring.
        self._init_ts = int(datetime.now(timezone.utc).timestamp())

    # ------------------------------------------------------------------ #
    # HTTP plumbing
    # ------------------------------------------------------------------ #

    @property
    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Intercom-Version": self.api_version,
        }

    @property
    def _session(self) -> requests.Session:
        """Lazily-built session.

        Built on first use rather than in ``__init__`` so the connector
        instance stays cheap to pickle when Spark ships it to executors for
        ``read_partition`` (see ``__getstate__``).
        """
        session = getattr(self, "_session_obj", None)
        if session is None:
            session = requests.Session()
            session.headers.update(self._headers)
            self._session_obj = session
        return session

    def __getstate__(self) -> dict:
        """Drop the live session so the connector pickles to executors."""
        state = dict(self.__dict__)
        state.pop("_session_obj", None)
        return state

    def _request(
        self,
        method: str,
        path: str,
        params: dict[str, str] | None = None,
        json_body: dict | None = None,
    ) -> dict:
        """Issue one API call, retrying 429/5xx with exponential backoff.

        Returns the parsed JSON body. Raises ``RuntimeError`` for any
        non-2xx status that survives the retry budget.
        """
        url = f"{self.base_url}{path}"
        backoff = INITIAL_BACKOFF_SECONDS
        response = None

        for attempt in range(MAX_RETRIES):
            response = self._session.request(
                method,
                url,
                params=params,
                json=json_body,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            if response.status_code not in RETRIABLE_STATUS_CODES:
                break
            if attempt == MAX_RETRIES - 1:
                break
            sleep_for = self._retry_delay(response, backoff)
            _LOG.warning(
                "Intercom %s %s returned %s; retrying in %.1fs (attempt %d/%d)",
                method,
                path,
                response.status_code,
                sleep_for,
                attempt + 1,
                MAX_RETRIES,
            )
            time.sleep(sleep_for)
            backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)

        if response is None or not 200 <= response.status_code < 300:
            status = response.status_code if response is not None else "no response"
            text = response.text[:500] if response is not None else ""
            raise RuntimeError(f"Intercom API error {status} for {method} {path}: {text}")

        self._respect_rate_limit(response)

        try:
            return response.json() or {}
        except ValueError as exc:
            raise RuntimeError(
                f"Intercom returned a non-JSON body for {method} {path}"
            ) from exc

    @staticmethod
    def _retry_delay(response: Any, backoff: float) -> float:
        """Honour ``Retry-After`` when present, else exponential backoff."""
        retry_after = response.headers.get("Retry-After") if response is not None else None
        if retry_after:
            try:
                return min(float(retry_after), MAX_BACKOFF_SECONDS)
            except (TypeError, ValueError):
                pass
        return backoff

    @staticmethod
    def _respect_rate_limit(response: Any) -> None:
        """Pause when the rolling 10s rate-limit bucket is exhausted.

        Intercom returns ``X-RateLimit-Remaining`` / ``X-RateLimit-Reset``
        (a Unix timestamp) on every call. We only sleep when the bucket is
        actually empty and the reset is imminent, so a stale or bogus header
        can never stall a run for long.
        """
        headers = getattr(response, "headers", None) or {}
        remaining_raw = headers.get("X-RateLimit-Remaining")
        reset_raw = headers.get("X-RateLimit-Reset")
        if remaining_raw is None or reset_raw is None:
            return
        try:
            remaining = int(remaining_raw)
            reset = int(reset_raw)
        except (TypeError, ValueError):
            return
        if remaining > 0:
            return
        wait = reset - int(time.time())
        if 0 < wait <= 30:
            _LOG.warning("Intercom rate limit exhausted; sleeping %ds", wait)
            time.sleep(wait)

    # ------------------------------------------------------------------ #
    # LakeflowConnect
    # ------------------------------------------------------------------ #

    def list_tables(self) -> list[str]:
        """Intercom has no resource-discovery endpoint; the set is static."""
        return list(SUPPORTED_TABLES)

    def get_table_schema(
        self, table_name: str, table_options: dict[str, str]
    ) -> StructType:
        self._validate_table(table_name)
        return TABLE_SCHEMAS[table_name]

    def read_table_metadata(
        self, table_name: str, table_options: dict[str, str]
    ) -> dict:
        self._validate_table(table_name)
        return dict(TABLE_METADATA[table_name])

    def read_table(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Single-driver read.

        Used directly for the non-partitioned tables and as the fallback for
        the partitioned ones (Spark's ``simpleStreamReader`` path and the
        batch fallback when ``get_partitions`` is unavailable).
        """
        self._validate_table(table_name)

        if table_name in _SNAPSHOT_TABLES:
            records: Iterator[dict] = iter(
                list(self._read_full(table_name, table_options))
            )
            offset: dict = {}
        elif table_name in _DESC_SORTED_TABLES:
            records, offset = self._read_desc_sorted_incremental(
                table_name, start_offset, table_options
            )
        elif table_name == "companies":
            records, offset = self._read_companies_incremental(
                start_offset, table_options
            )
        else:
            records, offset = self._read_window_sequential(
                table_name, start_offset, table_options
            )
        return self._emit(table_name, records), offset

    def read_table_deletes(
        self, table_name: str, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Tombstones for ``conversations`` via ``GET /conversations/deleted``.

        The endpoint returns ids only and accepts no time filter, so the
        full list is drained once per trigger. The returned offset is the
        connector's ``_init_ts``: a second call inside the same trigger sees
        ``end_offset == start_offset`` and stops, while the next trigger
        (fresh instance, newer ``_init_ts``) re-reads the feed.
        """
        self._validate_table(table_name)
        if table_name != "conversations":
            raise ValueError(
                f"Table '{table_name}' does not expose a delete feed; only "
                "'conversations' supports read_table_deletes()"
            )

        offset = {"cursor": self._init_ts}
        if start_offset and self._to_epoch(start_offset.get("cursor")) == self._init_ts:
            return iter([]), start_offset

        max_pages = self._parse_int(
            table_options.get("max_pages"), DEFAULT_MAX_PAGES, minimum=1
        )
        records: list[dict[str, Any]] = []
        page = 1
        while page <= max_pages:
            body = self._request(
                "GET",
                CONVERSATIONS_DELETED_PATH,
                params={"page": str(page), "per_page": str(self._per_page)},
            )
            batch = self._deleted_ids(body)
            if not batch:
                break
            for conversation_id in batch:
                # Only the primary key and cursor are required for a
                # tombstone; the API gives us nothing else.
                records.append({"id": conversation_id, "updated_at": self._init_ts})
            if not self._has_next_page(body, page, len(batch), self._per_page):
                break
            page += 1

        return iter(records), offset

    @staticmethod
    def _has_next_page(
        body: dict, page: int, batch_size: int, requested_per_page: int
    ) -> bool:
        """Decide whether a page-number-paginated feed has more pages.

        The ``pages`` envelope is authoritative and must win over the
        "a short page means the last page" heuristic, because this endpoint
        **silently clamps** ``per_page``: asking for 150 yields 60 rows and
        ``pages.per_page: 60``. Comparing 60 against the *requested* 150
        reads as "short page, we're done" and abandons the rest of the feed
        — on the workspace this was validated against that meant emitting 60
        of 1 082 tombstones, with no error to show for it.

        The heuristic is kept only for responses that carry no ``pages``
        object at all.
        """
        pages = body.get("pages")
        if isinstance(pages, dict):
            total_pages = pages.get("total_pages")
            if isinstance(total_pages, int):
                return page < total_pages
            return bool(pages.get("next"))
        return batch_size >= requested_per_page

    @staticmethod
    def _deleted_ids(body: dict) -> list[str]:
        """Extract conversation ids from the deleted-conversations envelope.

        The payload carries ids only. Different API versions have named the
        array ``data`` / ``conversations`` / ``ids`` and have wrapped the
        ids either as objects or as bare scalars, so all shapes are
        accepted.
        """
        for key in ("data", "conversations", "ids"):
            raw = body.get(key)
            if isinstance(raw, list):
                out = []
                for item in raw:
                    if isinstance(item, dict):
                        if item.get("id") is not None:
                            out.append(str(item["id"]))
                    elif item is not None:
                        out.append(str(item))
                return out
        return []

    # ------------------------------------------------------------------ #
    # SupportsPartitionedStream
    # ------------------------------------------------------------------ #

    def is_partitioned(self, table_name: str) -> bool:
        """Only range-queryable tables are worth splitting across executors."""
        return table_name in RANGE_QUERY_TABLES

    def latest_offset(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
    ) -> dict:
        """Advance the micro-batch boundary, never past ``_init_ts``.

        Metadata-only: no records are read here. The boundary moves forward
        by at most ``window_days * max_partitions_per_batch`` so a single
        micro-batch stays bounded, and it stops at ``_init_ts`` so
        Trigger.AvailableNow converges.
        """
        self._validate_table(table_name)

        start_raw = (start_offset or {}).get("cursor")
        if start_raw is None:
            # First call of the first run: the whole history is available.
            return {"cursor": self._init_ts}

        start = self._to_epoch(start_raw) or 0
        if start >= self._init_ts:
            # Caught up — returning the same value terminates the trigger.
            return {"cursor": start}

        step = self._window_seconds(table_options) * self._max_partitions(table_options)
        return {"cursor": min(self._init_ts, start + step)}

    def get_partitions(
        self,
        table_name: str,
        table_options: dict[str, str],
        start_offset: dict | None = None,
        end_offset: dict | None = None,
    ) -> Sequence[dict]:
        """Split the ``(start, end]`` cursor range into time-window partitions.

        Batch reads (both offsets ``None``) cover the whole table. For the
        non-range tables a single ``{"kind": "full"}`` descriptor is
        returned so batch reads still work — they simply are not split.
        """
        self._validate_table(table_name)

        # Nothing new between two identical offsets.
        if (
            start_offset is not None
            and end_offset is not None
            and start_offset == end_offset
        ):
            return []

        if table_name not in RANGE_QUERY_TABLES:
            # No range filter exists, so the table cannot be split by time —
            # a single full-read descriptor keeps batch reads working.
            # Streaming never reaches here (``is_partitioned`` is False).
            return [{"kind": "full"}]

        if start_offset is None and end_offset is None:
            start = self._resolve_start_cursor(None, table_options)
            end = self._init_ts
        else:
            start = self._resolve_start_cursor(start_offset, table_options)
            end = self._to_epoch((end_offset or {}).get("cursor")) or self._init_ts

        if start >= end:
            return []

        # Read-time lookback only — the stored offset stays exactly where the
        # previous batch ended, so the cursor never drifts backwards.
        lookback = self._parse_int(
            table_options.get("lookback_seconds"), DEFAULT_LOOKBACK_SECONDS, minimum=0
        )
        if start > 0 and lookback:
            start = max(0, start - lookback)

        window = self._window_seconds(table_options)
        max_partitions = self._max_partitions(table_options)
        span = end - start
        needed = math.ceil(span / window)
        if needed > max_partitions:
            # Widen the windows rather than dropping range coverage: Spark
            # commits ``end_offset`` regardless of what the partitions read,
            # so every second of (start, end] must be covered.
            window = math.ceil(span / max_partitions)

        partitions: list[dict] = []
        cursor = start
        while cursor < end:
            upper = min(cursor + window, end)
            partitions.append({"kind": "window", "since": cursor, "until": upper})
            cursor = upper
        return partitions

    def read_partition(
        self, table_name: str, partition: dict, table_options: dict[str, str]
    ) -> Iterator[dict]:
        """Read one partition. Runs on an executor — no driver state used."""
        self._validate_table(table_name)

        if partition.get("kind") == "full":
            yield from self._emit(table_name, self._read_full(table_name, table_options))
            return

        since = self._to_epoch(partition.get("since")) or 0
        until = self._to_epoch(partition.get("until")) or self._init_ts
        yield from self._emit(
            table_name, self._read_window(table_name, since, until, table_options)
        )

    def _emit(self, table_name: str, records: Iterator[dict]) -> Iterator[dict]:
        """Final shaping applied to every record on its way out.

        Lazy on purpose: the callers of ``read_table`` / ``read_partition``
        stop consuming once they have enough rows, and the underlying reads
        (notably ``conversation_parts``, which costs one detail request per
        conversation) must stop with them.
        """
        schema = TABLE_SCHEMAS.get(table_name)
        for record in records:
            if schema is None or not isinstance(record, dict):
                yield record
                continue
            cleaned = _null_empty_structs(record, schema)
            yield cleaned if isinstance(cleaned, dict) else record

    # ------------------------------------------------------------------ #
    # Window reads (range-queryable tables)
    # ------------------------------------------------------------------ #

    def _read_window(
        self,
        table_name: str,
        since: int,
        until: int,
        table_options: dict[str, str],
    ) -> Iterator[dict]:
        """Fetch every record whose cursor falls in ``(since, until)``."""
        if table_name == "conversation_parts":
            yield from self._read_conversation_parts(since, until, table_options)
            return
        if table_name == "activity_logs":
            yield from self._read_activity_logs(since, until, table_options)
            return
        yield from self._search(table_name, since, until, table_options)

    def _read_window_sequential(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
    ) -> tuple[Iterator[dict], dict]:
        """Sliding-window read for the single-driver path.

        The window is drained in full — ``max_records_per_batch`` cannot
        truncate it without losing the un-read tail (the offset advances to
        the window end regardless of how many records were consumed), so it
        is advisory here and ``window_days`` is the real batch-size control.
        """
        start = self._resolve_start_cursor(start_offset, table_options)
        if start >= self._init_ts:
            return iter([]), (start_offset or {"cursor": start})

        if start <= 0:
            # Cold start: no lower bound is known, so cover everything up to
            # the init-time cap in one batch.
            end = self._init_ts
        else:
            step = (
                self._window_seconds(table_options)
                * self._max_partitions(table_options)
            )
            end = min(self._init_ts, start + step)

        lookback = self._parse_int(
            table_options.get("lookback_seconds"), DEFAULT_LOOKBACK_SECONDS, minimum=0
        )
        read_since = max(0, start - lookback) if start > 0 else start

        records = list(self._read_window(table_name, read_since, end, table_options))
        self._warn_if_over_budget(table_name, len(records), table_options)
        return iter(records), {"cursor": end}

    def _search(
        self,
        table_name: str,
        since: int,
        until: int,
        table_options: dict[str, str],
    ) -> Iterator[dict]:
        """Page through one of the three Search APIs for a cursor window."""
        path, records_key = SEARCH_ENDPOINTS[table_name]
        lower, upper = since, until
        if table_name == "contacts":
            lower, upper = self._pad_for_day_bucketing(since, until)

        query = self._range_query("updated_at", lower, upper)
        max_pages = self._parse_int(
            table_options.get("max_pages"), DEFAULT_MAX_PAGES, minimum=1
        )

        pagination: dict[str, Any] = {"per_page": self._per_page}
        pages_read = 0
        while pages_read < max_pages:
            body = self._request(
                "POST",
                path,
                json_body={"query": query, "pagination": dict(pagination)},
            )
            batch = body.get(records_key) or []
            yield from batch
            pages_read += 1

            starting_after = self._next_starting_after(body)
            if not starting_after or not batch:
                return
            pagination["starting_after"] = starting_after

        _LOG.warning(
            "Intercom %s search stopped after max_pages=%d; increase max_pages "
            "or reduce window_days if data is missing",
            table_name,
            max_pages,
        )

    def _read_activity_logs(
        self, since: int, until: int, table_options: dict[str, str]
    ) -> Iterator[dict]:
        """``GET /admins/activity_logs`` — ``created_at_after`` is required."""
        path, records_key = LIST_ENDPOINTS["activity_logs"]
        params = {
            "created_at_after": str(max(0, since)),
            "created_at_before": str(until),
        }
        yield from self._paginate_get(path, records_key, params, table_options)

    def _read_conversation_parts(
        self, since: int, until: int, table_options: dict[str, str]
    ) -> Iterator[dict]:
        """Fan out from conversations to their nested ``conversation_parts``.

        Parts have no list or search endpoint of their own: the only way to
        read them is to fetch each conversation's detail payload, which
        embeds ``conversation_parts.conversation_parts[]``. We therefore
        search for the conversations touched in this window and re-read each
        one. The parent id is injected onto every part because parts carry
        no back-reference (it is half of their composite primary key).

        Cost is O(conversations updated in the window) detail calls — keep
        ``window_days`` small on busy workspaces.
        """
        for conversation in self._search("conversations", since, until, table_options):
            conversation_id = conversation.get("id")
            if conversation_id is None:
                continue
            path = CONVERSATION_DETAIL_PATH.format(conversation_id=conversation_id)
            detail = self._request("GET", path)
            wrapper = detail.get("conversation_parts") or {}
            parts = wrapper.get("conversation_parts") or []
            for part in parts:
                if not isinstance(part, dict):
                    continue
                enriched = dict(part)
                enriched["conversation_id"] = str(conversation_id)
                yield enriched

    # ------------------------------------------------------------------ #
    # Non-range tables
    # ------------------------------------------------------------------ #

    def _read_full(
        self, table_name: str, table_options: dict[str, str]
    ) -> Iterator[dict]:
        """Unfiltered read of a whole table (snapshot / batch fallback)."""
        if table_name == "data_attributes":
            yield from self._read_data_attributes(table_options)
            return
        if table_name == "companies":
            yield from self._read_companies(table_options)
            return
        if table_name in SEARCH_ENDPOINTS:
            yield from self._search(table_name, 0, self._init_ts, table_options)
            return
        if table_name == "conversation_parts":
            yield from self._read_conversation_parts(0, self._init_ts, table_options)
            return
        if table_name == "activity_logs":
            yield from self._read_activity_logs(0, self._init_ts, table_options)
            return

        path, records_key = LIST_ENDPOINTS[table_name]
        yield from self._paginate_get(path, records_key, {}, table_options)

    def _read_data_attributes(
        self, table_options: dict[str, str]
    ) -> Iterator[dict]:
        """Read both attribute models.

        ``GET /data_attributes`` requires a ``model``; ``contact`` and
        ``company`` are the only supported values (``conversation`` was
        removed and now returns HTTP 422). The attribute ``id`` is only
        unique within a model, so the request's model is stamped onto every
        record to make the composite key well-defined.
        """
        path, records_key = LIST_ENDPOINTS["data_attributes"]
        models = table_options.get("models")
        selected = (
            [m.strip() for m in models.split(",") if m.strip()]
            if models
            else list(DATA_ATTRIBUTE_MODELS)
        )
        for model in selected:
            body = self._request("GET", path, params={"model": model})
            for record in body.get(records_key) or []:
                if not isinstance(record, dict):
                    continue
                enriched = dict(record)
                enriched["model"] = model
                yield enriched

    def _read_companies(self, table_options: dict[str, str]) -> Iterator[dict]:
        """Full company scan.

        ``POST /companies/list`` uses classic page-number pagination and can
        only reach 10 000 companies. Workspaces above that must set the
        ``use_scroll`` table option, which switches to ``GET
        /companies/scroll``. Scroll is *not* the default because only one
        scroll may be open per app, it expires after 60 idle seconds, and a
        mid-scroll failure cannot be resumed — it must restart from scratch.
        """
        if self._parse_bool(table_options.get("use_scroll")):
            yield from self._scroll_companies(table_options)
            return

        max_pages = self._parse_int(
            table_options.get("max_pages"), DEFAULT_MAX_PAGES, minimum=1
        )
        # This endpoint rejects per_page > 60 outright (see
        # COMPANIES_LIST_MAX_PER_PAGE); the connector's global default is 150.
        per_page = min(self._per_page, COMPANIES_LIST_MAX_PER_PAGE)
        page = 1
        while page <= max_pages:
            body = self._request(
                "POST",
                COMPANIES_LIST_PATH,
                json_body={"page": page, "per_page": per_page},
            )
            batch = body.get("data") or []
            yield from batch
            if not batch:
                return
            pages = body.get("pages") or {}
            total_pages = pages.get("total_pages")
            if not pages.get("next") and not (
                isinstance(total_pages, int) and page < total_pages
            ):
                return
            page += 1

    def _scroll_companies(self, table_options: dict[str, str]) -> Iterator[dict]:
        """Iterate companies beyond the 10 000-record List API ceiling."""
        max_pages = self._parse_int(
            table_options.get("max_pages"), DEFAULT_MAX_PAGES, minimum=1
        )
        params: dict[str, str] = {}
        for _ in range(max_pages):
            body = self._request("GET", COMPANIES_SCROLL_PATH, params=params or None)
            batch = body.get("data") or []
            yield from batch
            scroll_param = body.get("scroll_param")
            # An empty page or a dropped scroll_param marks the end; the
            # scroll cannot be resumed from the middle either way.
            if not batch or not scroll_param:
                return
            params = {"scroll_param": str(scroll_param)}

    def _read_companies_incremental(
        self, start_offset: dict, table_options: dict[str, str]
    ) -> tuple[Iterator[dict], dict]:
        """Client-side ``updated_at`` filtering over a full company scan.

        Intercom exposes no server-side modified-since filter on the
        Companies endpoints, and the list is not ordered by ``updated_at``,
        so the collection cannot be truncated part-way without silently
        dropping companies. The scan is therefore drained in full and the
        cursor is applied per record.
        """
        since = self._resolve_start_cursor(start_offset, table_options)
        if since >= self._init_ts:
            return iter([]), (start_offset or {"cursor": since})

        records: list[dict[str, Any]] = []
        max_seen = since
        for company in self._read_companies(table_options):
            cursor = self._to_epoch(company.get("updated_at"))
            if since > 0 and cursor is not None and cursor <= since:
                continue
            records.append(company)
            if cursor is not None and cursor > max_seen:
                max_seen = cursor

        self._warn_if_over_budget("companies", len(records), table_options)
        return iter(records), self._advance(start_offset, since, max_seen)

    def _read_desc_sorted_incremental(
        self,
        table_name: str,
        start_offset: dict,
        table_options: dict[str, str],
    ) -> tuple[Iterator[dict], dict]:
        """Incremental read for ``articles`` / ``help_center_collections``.

        Neither endpoint accepts a ``since``-style filter, but both are
        deterministically sorted ``updated_at`` **descending**, so paging
        from the top and stopping once a whole page falls at or below the
        stored cursor gives incremental behaviour without a server-side
        filter. The check is per page (never mid-page) so a page that
        straddles the cursor boundary is still consumed in full.
        """
        since = self._resolve_start_cursor(start_offset, table_options)
        if since >= self._init_ts:
            return iter([]), (start_offset or {"cursor": since})

        path, records_key = LIST_ENDPOINTS[table_name]
        max_pages = self._parse_int(
            table_options.get("max_pages"), DEFAULT_MAX_PAGES, minimum=1
        )
        params: dict[str, str] = {"per_page": str(self._per_page)}

        records: list[dict[str, Any]] = []
        max_seen = since
        pages_read = 0
        while pages_read < max_pages:
            body = self._request("GET", path, params=dict(params))
            batch = body.get(records_key) or []
            pages_read += 1

            page_max = since
            for record in batch:
                cursor = self._to_epoch(record.get("updated_at"))
                if cursor is not None and cursor > page_max:
                    page_max = cursor
                if since > 0 and cursor is not None and cursor <= since:
                    continue
                records.append(record)
                if cursor is not None and cursor > max_seen:
                    max_seen = cursor

            if not batch or page_max <= since:
                # Descending order: nothing newer can appear further down.
                break
            starting_after = self._next_starting_after(body)
            if not starting_after:
                break
            params["starting_after"] = starting_after

        self._warn_if_over_budget(table_name, len(records), table_options)
        return iter(records), self._advance(start_offset, since, max_seen)

    # ------------------------------------------------------------------ #
    # Pagination helpers
    # ------------------------------------------------------------------ #

    def _paginate_get(
        self,
        path: str,
        records_key: str,
        params: dict[str, str],
        table_options: dict[str, str],
    ) -> Iterator[dict]:
        """Cursor-paginate a ``GET`` list endpoint via ``pages.next``.

        The small admin-curated endpoints (admins/teams/tags/segments/
        data_attributes/ticket_types) return no ``pages`` object at all;
        "no next cursor" then simply means "single page", which is exactly
        the same stop condition.
        """
        max_pages = self._parse_int(
            table_options.get("max_pages"), DEFAULT_MAX_PAGES, minimum=1
        )
        query = dict(params)
        query["per_page"] = str(self._per_page)

        for _ in range(max_pages):
            body = self._request("GET", path, params=dict(query))
            batch = body.get(records_key) or []
            yield from batch
            starting_after = self._next_starting_after(body)
            if not starting_after or not batch:
                return
            query["starting_after"] = starting_after

    @staticmethod
    def _next_starting_after(body: dict) -> str | None:
        """Pull ``pages.next.starting_after`` out of a response envelope.

        Intercom returns ``pages.next`` as an object holding the opaque
        cursor; some endpoints historically returned a bare cursor string.
        Anything else (``null``, a URL) means "no more pages".
        """
        pages = body.get("pages")
        if not isinstance(pages, dict):
            return None
        nxt = pages.get("next")
        if isinstance(nxt, dict):
            cursor = nxt.get("starting_after")
            return str(cursor) if cursor else None
        if isinstance(nxt, str) and nxt and not nxt.startswith("http"):
            return nxt
        return None

    @staticmethod
    def _range_query(field: str, since: int, until: int) -> dict:
        """Build a Search API query for ``since < field < until``.

        Only ``>`` and ``<`` are used: ``=``/``!=`` are rejected for
        timestamp fields, and the connector always has both bounds (the
        upper one is the init-time cap), so the always-true
        ``created_at > 0`` idiom is only needed for a cold start.
        """
        filters = []
        if since > 0:
            filters.append({"field": field, "operator": ">", "value": since})
        filters.append({"field": field, "operator": "<", "value": until})
        if len(filters) == 1:
            return filters[0]
        return {"operator": "AND", "value": filters}

    @staticmethod
    def _pad_for_day_bucketing(since: int, until: int) -> tuple[int, int]:
        """Widen a contacts window to survive UTC-calendar-day bucketing.

        Contacts Search normalises every timestamp filter down to the start
        of its UTC day, so ``updated_at > t`` really means "day(updated_at)
        > day(t)". Snapping the bounds to day boundaries and padding one day
        outwards guarantees no record inside the window is filtered out. The
        extra records at the edges are re-delivered rows on a ``cdc`` table
        and are deduplicated by the upsert.
        """
        lower = max(0, (since // _SECONDS_PER_DAY) * _SECONDS_PER_DAY - _SECONDS_PER_DAY)
        upper = (until // _SECONDS_PER_DAY) * _SECONDS_PER_DAY + _SECONDS_PER_DAY
        return lower, upper

    # ------------------------------------------------------------------ #
    # Offsets / options
    # ------------------------------------------------------------------ #

    def _resolve_start_cursor(
        self, start_offset: dict | None, table_options: dict[str, str]
    ) -> int:
        """Resolve the lower cursor bound: offset, then option, then epoch."""
        cursor = (start_offset or {}).get("cursor")
        if cursor is not None:
            return self._to_epoch(cursor) or 0
        configured = table_options.get("start_timestamp")
        if configured:
            return self._to_epoch(configured) or 0
        return 0

    def _advance(self, start_offset: dict | None, since: int, max_seen: int) -> dict:
        """Build the next offset, capped at ``_init_ts``.

        Returning ``start_offset`` unchanged when nothing moved is what
        signals "no more data" to the framework.
        """
        if max_seen <= since:
            return start_offset or {"cursor": since}
        return {"cursor": min(max_seen, self._init_ts)}

    def _window_seconds(self, table_options: dict[str, str]) -> int:
        """Partition width. ``window_seconds`` overrides ``window_days``."""
        explicit = table_options.get("window_seconds")
        if explicit:
            return self._parse_int(explicit, DEFAULT_WINDOW_DAYS * _SECONDS_PER_DAY, 1)
        days = self._parse_int(
            table_options.get("window_days"), DEFAULT_WINDOW_DAYS, minimum=1
        )
        return days * _SECONDS_PER_DAY

    def _max_partitions(self, table_options: dict[str, str]) -> int:
        return self._parse_int(
            table_options.get("max_partitions_per_batch"),
            DEFAULT_MAX_PARTITIONS_PER_BATCH,
            minimum=1,
        )

    @staticmethod
    def _warn_if_over_budget(
        table_name: str, count: int, table_options: dict[str, str]
    ) -> None:
        """``max_records_per_batch`` is advisory for these reads.

        Both the window reads and the client-side-filtered reads must be
        drained completely — truncating them would advance the cursor past
        records that were never emitted. The option is honoured as a warning
        so operators can shrink ``window_days`` instead.
        """
        try:
            budget = int(table_options.get("max_records_per_batch") or 0)
        except (TypeError, ValueError):
            budget = 0
        if budget <= 0:
            budget = DEFAULT_MAX_RECORDS_PER_BATCH
        if count > budget:
            _LOG.warning(
                "Intercom %s returned %d records, above max_records_per_batch=%d; "
                "reduce 'window_days' to shrink micro-batches",
                table_name,
                count,
                budget,
            )

    # ------------------------------------------------------------------ #
    # Small utilities
    # ------------------------------------------------------------------ #

    def _validate_table(self, table_name: str) -> None:
        if table_name not in SUPPORTED_TABLES:
            raise ValueError(
                f"Table '{table_name}' is not supported. "
                f"Supported tables: {list(SUPPORTED_TABLES)}"
            )

    @staticmethod
    def _to_epoch(value: Any) -> int | None:
        """Coerce a cursor value to Unix epoch seconds.

        Intercom returns plain integers, but offsets round-trip through JSON
        checkpoints and stand-in sources may hand back numeric or ISO-8601
        strings, so all three are accepted. Unparseable values return
        ``None`` and are treated as "no cursor" rather than raising.
        """
        if value is None or isinstance(value, bool):
            return None
        if isinstance(value, int):
            return value
        if isinstance(value, float):
            return int(value)
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return None
            try:
                return int(text)
            except ValueError:
                pass
            try:
                return int(float(text))
            except ValueError:
                pass
            try:
                parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            except ValueError:
                return None
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return int(parsed.timestamp())
        return None

    @staticmethod
    def _parse_int(
        raw: Any, default: int, minimum: int | None = None, maximum: int | None = None
    ) -> int:
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return default
        if minimum is not None:
            value = max(value, minimum)
        if maximum is not None:
            value = min(value, maximum)
        return value

    @staticmethod
    def _parse_bool(raw: Any) -> bool:
        if isinstance(raw, bool):
            return raw
        if raw is None:
            return False
        return str(raw).strip().lower() in ("1", "true", "yes", "y", "on")

    def __repr__(self) -> str:
        return (
            f"IntercomLakeflowConnect(region={self.region!r}, "
            f"api_version={self.api_version!r})"
        )
