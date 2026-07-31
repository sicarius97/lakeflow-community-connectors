"""Custom simulator handlers for the Intercom endpoints the declarative
param-role pipeline cannot express.

Two reasons an endpoint lands here.

**1. The query and/or the pagination live in the request body**, which the
declarative pipeline never sees:

* ``POST /contacts/search`` / ``/conversations/search`` / ``/tickets/search``
  — a structured ``{"query": ..., "pagination": ...}`` body.
* ``POST /companies/list`` — classic page-number pagination in the body.
* ``GET /companies/scroll`` — the Scroll API's opaque ``scroll_param``.

Modelling these faithfully matters for this connector specifically: it is a
partitioned-stream connector, so a micro-batch issues one search per time
window. If the stand-in ignored the body filters, every window would return
the whole corpus and the partitions would overlap. With real filtering the
windows stay disjoint, exactly as against the live API.

**2. The endpoint needs far-future records seeded with an integer cursor.**
The declarative ``synthesize_future_records:`` directive writes ISO-8601
*strings*, but every Intercom timestamp is a Unix epoch *integer*
(``LongType`` in the connector's schemas), so the directive's records fail
schema parsing on arrival. ``companies_list``, ``companies_scroll`` and
``cursor_list`` therefore append their own epoch-integer clones via
``_with_future_records``. The connector caps its returned offset at its init
time, so those records must never push the checkpoint past the cap.
"""

from __future__ import annotations

import copy
import json
import math
from typing import Any

from requests.models import PreparedRequest, Response

from databricks.labs.community_connector.source_simulator.cassette import (
    ResponseRecord,
)
from databricks.labs.community_connector.source_simulator.interceptor import (
    response_from_record,
)

_DEFAULT_PER_PAGE = 50
_MAX_PER_PAGE = 150
_FUTURE_RECORDS = 3
#: ~10 years of seconds past the corpus, well beyond any init-time cap.
_FUTURE_OFFSET_SECONDS = 315_360_000


def search(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:
    """Serve ``POST /{contacts,conversations,tickets}/search``.

    Applies the body's ``query`` filters to the corpus, then paginates with
    ``pagination.per_page`` / ``pagination.starting_after`` and renders
    Intercom's ``pages`` envelope.
    """
    body = _parse_body(prep.body)
    # Seed far-future rows here too: a Search read that forgot its upper
    # bound would pull them in and drive its offset past the connector's
    # init-time cap, which is exactly what the termination test must catch.
    records = _with_future_records(_records(corpus, spec), "updated_at")

    filters = _flatten_query(body.get("query"))
    filtered = [r for r in records if _matches_all(r, filters)]

    pagination = body.get("pagination") or {}
    per_page = _clamp_per_page(pagination.get("per_page"))
    offset = _to_int(pagination.get("starting_after"), 0)

    page = filtered[offset : offset + per_page]
    payload = _list_payload(
        records_key=_records_key(spec, "data"),
        page=page,
        total=len(filtered),
        offset=offset,
        per_page=per_page,
        envelope_type=_envelope_type(spec),
    )
    return _build_response(prep, 200, payload)


def cursor_list(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:
    """Serve a cursor-paginated ``GET`` list (``/articles``, help-center
    collections).

    Pagination is Intercom's ``pages.next.starting_after`` cursor, which the
    connector follows until it goes null. The only reason this is not a
    declarative endpoint is the far-future seeding: see the module docstring
    on why ``synthesize_future_records:`` cannot be used for an integer
    cursor.
    """
    records = _with_future_records(_records(corpus, spec), "updated_at")

    per_page = _clamp_per_page(_query_param(prep.url, "per_page"))
    offset = _to_int(_query_param(prep.url, "starting_after"), 0)

    page = records[offset : offset + per_page]
    payload = _list_payload(
        records_key=_records_key(spec, "data"),
        page=page,
        total=len(records),
        offset=offset,
        per_page=per_page,
        envelope_type=_envelope_type(spec),
    )
    return _build_response(prep, 200, payload)


def companies_list(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:
    """Serve ``POST /companies/list`` (page-number pagination in the body)."""
    body = _parse_body(prep.body)
    records = _with_future_records(_records(corpus, spec), "updated_at")

    per_page = _clamp_per_page(body.get("per_page"))
    page_number = max(1, _to_int(body.get("page"), 1))
    offset = (page_number - 1) * per_page

    page = records[offset : offset + per_page]
    payload = _list_payload(
        records_key=_records_key(spec, "data"),
        page=page,
        total=len(records),
        offset=offset,
        per_page=per_page,
        envelope_type="list",
    )
    return _build_response(prep, 200, payload)


def companies_scroll(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:
    """Serve ``GET /companies/scroll``.

    ``scroll_param`` is an opaque token; here it just encodes the next
    offset. The end of a scroll is signalled by an empty ``data`` array and
    a null ``scroll_param``, matching the live API.
    """
    records = _with_future_records(_records(corpus, spec), "updated_at")
    offset = _to_int(_query_param(prep.url, "scroll_param"), 0)
    per_page = _MAX_PER_PAGE

    page = records[offset : offset + per_page]
    next_offset = offset + len(page)
    payload: dict[str, Any] = {
        "type": "list",
        "data": page,
        "total_count": len(records),
        "scroll_param": str(next_offset) if page and next_offset < len(records) else None,
        "pages": {"type": "pages"},
    }
    return _build_response(prep, 200, payload)


def activity_log_list(prep: PreparedRequest, spec: Any, corpus: Any) -> Response:
    """Serve ``GET /admins/activity_logs``.

    Behaviourally identical to the declarative endpoint this replaces --
    ``created_at_after``/``created_at_before`` are exclusive bounds on
    ``created_at`` and the response is a single unpaginated page. The only
    reason it is a handler is the far-future seeding, which the declarative
    ``synthesize_future_records:`` directive cannot express for an integer
    cursor (see the module docstring). Without those rows, this table's
    ``_init_ts`` cap was never exercised: every corpus record sits in the
    past, so a connector that forgot ``created_at_before`` would still have
    looked correct.
    """
    records = _with_future_records(_records(corpus, spec), "created_at")

    after_raw = _query_param(prep.url, "created_at_after")
    before_raw = _query_param(prep.url, "created_at_before")
    after = _to_int(after_raw, 0) if after_raw is not None else None
    before = _to_int(before_raw, 0) if before_raw is not None else None
    filtered = [
        r
        for r in records
        if (after is None or _to_int(r.get("created_at"), 0) > after)
        and (before is None or _to_int(r.get("created_at"), 0) < before)
    ]

    payload = {
        "type": _envelope_type(spec),
        _records_key(spec, "activity_logs"): filtered,
        "pages": {
            "type": "pages",
            "page": 1,
            "per_page": _MAX_PER_PAGE,
            "total_pages": 1,
            "next": None,
        },
    }
    return _build_response(prep, 200, payload)


# ---------------------------------------------------------------------------
# query evaluation
# ---------------------------------------------------------------------------


def _flatten_query(query: Any) -> list[dict[str, Any]]:
    """Collapse a Search API query tree into a flat list of leaf filters.

    Intercom allows two levels of ``AND``/``OR`` nesting. The connector only
    ever emits a single ``AND`` group (an ``updated_at`` lower and upper
    bound), so nested groups are flattened and evaluated conjunctively; an
    ``OR`` group would be evaluated more strictly than the live API, which
    is acceptable for a stand-in and is never exercised here.
    """
    if not isinstance(query, dict):
        return []
    value = query.get("value")
    if isinstance(value, list):
        out: list[dict[str, Any]] = []
        for child in value:
            out.extend(_flatten_query(child))
        return out
    if "field" in query and "operator" in query:
        return [query]
    return []


def _matches_all(record: dict[str, Any], filters: list[dict[str, Any]]) -> bool:
    return all(_matches(record, f) for f in filters)


def _matches(record: dict[str, Any], flt: dict[str, Any]) -> bool:
    field = flt.get("field")
    operator = flt.get("operator")
    expected = flt.get("value")
    if not isinstance(field, str):
        return True

    actual = record.get(field)
    if actual is None:
        # Absent values never satisfy a bound; "!=" is the one exception.
        return operator == "!="

    actual_cmp, expected_cmp = _coerce_pair(actual, expected)
    try:
        if operator == ">":
            return actual_cmp > expected_cmp
        if operator == "<":
            return actual_cmp < expected_cmp
        if operator == ">=":
            return actual_cmp >= expected_cmp
        if operator == "<=":
            return actual_cmp <= expected_cmp
        if operator == "=":
            return actual_cmp == expected_cmp
        if operator == "!=":
            return actual_cmp != expected_cmp
        if operator == "IN":
            return actual_cmp in _as_list(expected)
        if operator == "NIN":
            return actual_cmp not in _as_list(expected)
        if operator == "~":
            return str(expected) in str(actual)
        if operator == "!~":
            return str(expected) not in str(actual)
        if operator == "^":
            return str(actual).startswith(str(expected))
        if operator == "$":
            return str(actual).endswith(str(expected))
    except TypeError:
        return False
    # Unknown operator: do not silently drop the record.
    return True


def _coerce_pair(actual: Any, expected: Any) -> tuple[Any, Any]:
    """Make the record value and the filter value comparable.

    Intercom accepts timestamp filter values as either integers or numeric
    strings, so the string form is coerced up to the record's numeric type.
    """
    if isinstance(actual, bool) or isinstance(expected, bool):
        return actual, expected
    if isinstance(actual, (int, float)) and isinstance(expected, str):
        try:
            return actual, type(actual)(expected)
        except (TypeError, ValueError):
            return str(actual), expected
    if isinstance(expected, (int, float)) and isinstance(actual, str):
        try:
            return type(expected)(actual), expected
        except (TypeError, ValueError):
            return actual, str(expected)
    return actual, expected


def _as_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        return [v.strip() for v in value.split(",")]
    return [value]


# ---------------------------------------------------------------------------
# response rendering
# ---------------------------------------------------------------------------


def _list_payload(
    *,
    records_key: str,
    page: list[dict[str, Any]],
    total: int,
    offset: int,
    per_page: int,
    envelope_type: str,
) -> dict[str, Any]:
    """Render Intercom's list/search envelope with a ``pages`` cursor."""
    next_offset = offset + len(page)
    has_more = bool(page) and next_offset < total
    return {
        "type": envelope_type,
        records_key: page,
        "total_count": total,
        "pages": {
            "type": "pages",
            "page": (offset // per_page) + 1 if per_page else 1,
            "per_page": per_page,
            "total_pages": math.ceil(total / per_page) if per_page else 1,
            "next": (
                {"per_page": per_page, "starting_after": str(next_offset)}
                if has_more
                else None
            ),
        },
    }


def _with_future_records(
    records: list[dict[str, Any]], cursor_field: str
) -> list[dict[str, Any]]:
    """Append far-future clones so init-time cap behaviour is exercised.

    Idempotent in spirit: the clones are derived from the corpus on every
    call, never written back to it.
    """
    if not records:
        return records
    template = records[-1]
    base = _to_int(template.get(cursor_field), 0) + _FUTURE_OFFSET_SECONDS
    clones = []
    for i in range(_FUTURE_RECORDS):
        clone = copy.deepcopy(template)
        clone["id"] = f"{template.get('id', 'future')}-future-{i}"
        clone[cursor_field] = base + (i * 3600)
        clones.append(clone)
    return list(records) + clones


def _records(corpus: Any, spec: Any) -> list[dict[str, Any]]:
    name = getattr(spec, "corpus", None)
    records = corpus.get(name) if name else None
    return records if isinstance(records, list) else []


def _records_key(spec: Any, default: str) -> str:
    wrapper = getattr(getattr(spec, "response", None), "wrapper", None)
    return getattr(wrapper, "records_key", None) or default


def _envelope_type(spec: Any) -> str:
    """Intercom labels search envelopes per object (``ticket.list``, ...)."""
    wrapper = getattr(getattr(spec, "response", None), "wrapper", None)
    extras = getattr(wrapper, "extras", None) or {}
    return str(extras.get("type", "list"))


def _build_response(
    prep: PreparedRequest, status: int, payload: dict[str, Any]
) -> Response:
    body = json.dumps(payload, ensure_ascii=False)
    record = ResponseRecord(
        status_code=status,
        headers={"Content-Type": "application/json"},
        body_text=body,
        body_b64=None,
        encoding="utf-8",
        url=prep.url,
    )
    return response_from_record(record, prep)


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------


def _parse_body(body: Any) -> dict[str, Any]:
    if body is None:
        return {}
    if isinstance(body, (bytes, bytearray)):
        try:
            text = body.decode("utf-8")
        except UnicodeDecodeError:
            return {}
    else:
        text = str(body)
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _query_param(url: str | None, name: str) -> str | None:
    if not url or "?" not in url:
        return None
    from urllib.parse import parse_qs, urlsplit

    values = parse_qs(urlsplit(url).query).get(name)
    return values[0] if values else None


def _clamp_per_page(raw: Any) -> int:
    value = _to_int(raw, _DEFAULT_PER_PAGE)
    return max(1, min(value, _MAX_PER_PAGE))


def _to_int(raw: Any, default: int) -> int:
    if raw is None:
        return default
    try:
        return int(raw)
    except (TypeError, ValueError):
        return default
