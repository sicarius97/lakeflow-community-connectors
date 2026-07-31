# **Intercom API Documentation**

This document maps each connector table to its underlying **Intercom REST API**
(`api.intercom.io`) endpoint(s), authentication, pagination, incremental-sync
strategy, schemas, and rate-limit behavior. It targets the core Intercom
customer-messaging/support objects supported by both Airbyte and Fivetran:
contacts, companies, conversations (+ conversation parts), admins, teams,
tags, segments, articles, help center collections, data attributes, tickets,
ticket types, and admin activity logs.

- Official API base: `https://api.intercom.io` (+ EU/AU regional hosts, see
  Authorization section)
- API version pinned by the connector: **`2.16`** (latest stable at time of
  writing; sent via the `Intercom-Version` header — see below)
- Primary reference: https://developers.intercom.com/docs/references/rest-api/api.intercom.io
- Machine-readable spec used to verify every endpoint/schema/parameter in this
  document: https://github.com/intercom/Intercom-OpenAPI (`descriptions/2.16/api.intercom.io.yaml`)

---

## **Authorization**

### Preferred method: Access token (Bearer)

The connector uses a **stored, long-lived Intercom access token** generated
from a Developer Hub app (or a Private App token from Settings → Developers →
Personal Access Tokens). It is sent as a Bearer token on every request:

```
Authorization: Bearer <ACCESS_TOKEN>
Accept: application/json
Intercom-Version: 2.16
```

- `Authorization` — required on every call. HTTP 401 is returned if missing/invalid.
- `Accept: application/json` — required; the API also accepts
  `Content-Type: application/json` on POST/PUT bodies.
- `Intercom-Version` — **required to pin the response shape**. If omitted,
  Intercom defaults to the version configured on the app/token, which can
  silently change server-side over time and break field parsing. The
  connector pins `2.16` (highest stable value in the `intercom_version` enum
  as of this research). Accepted values run from `1.0` through `2.16`.

### OAuth 2.0 (alternative; not the connector's default)

Intercom also supports OAuth 2.0 for apps installed by third-party workspaces
(used by Airbyte Cloud). Per the connector convention, if OAuth is used the
connector **stores** `client_id`, `client_secret`, and `refresh_token`/
`access_token` and exchanges/refreshes them at runtime — it does **not** run
a user-facing OAuth consent flow. For a single-workspace batch connector, a
directly issued **access token** (above) is simpler and is the documented
path used by Airbyte's self-hosted/OSS mode and by this connector.

### Base URLs — region matters

Intercom workspaces are hosted in one of three regions; **the wrong host
returns 404/expired-token errors even with a valid token**, because tokens
are region-scoped:

| Region | Base URL |
|--------|----------|
| US (default) | `https://api.intercom.io` |
| EU | `https://api.eu.intercom.io` |
| Australia | `https://api.au.intercom.io` |

The connector must let the user select/confirm the workspace region (it
cannot be reliably derived from the token string) and use the matching host
for every request.

### Example authenticated request

```bash
curl --request GET \
  --url 'https://api.intercom.io/contacts?per_page=50' \
  --header 'Authorization: Bearer <ACCESS_TOKEN>' \
  --header 'Accept: application/json' \
  --header 'Intercom-Version: 2.16'
```

---

## **Object List**

The object list is **static** — Intercom does not expose a dynamic
"list resource types" endpoint; the set of top-level REST resources is fixed
and documented. In-scope tables for this batch (all share a homogeneous
Bearer + `Intercom-Version` + JSON-envelope pattern, differing mainly in
pagination style — see per-table detail below):

| Table | Endpoint (list/retrieve) | Layering |
|-------|--------------------------|----------|
| `contacts` | `GET /contacts` (list), `POST /contacts/search` (incremental) | Account-level. |
| `companies` | `POST /companies/list` (list), `GET /companies/scroll` (bulk >10k) | Account-level. |
| `conversations` | `GET /conversations` (list), `POST /conversations/search` (incremental), `GET /conversations/{id}` (detail) | Account-level. |
| `conversation_parts` | **Nested only** — returned inside `GET /conversations/{conversation_id}` as the `conversation_parts.conversation_parts[]` array. No standalone list/search endpoint exists. | Sub-object of `conversations`. |
| `admins` | `GET /admins` | Account-level. |
| `teams` | `GET /teams` | Account-level. |
| `tags` | `GET /tags` | Account-level. |
| `segments` | `GET /segments` | Account-level. |
| `articles` | `GET /articles` | Account-level (may reference a parent `help_center_collection` via `parent_ids`). |
| `help_center_collections` | `GET /help_center/collections` | Account-level (collections can nest under other collections via `parent_id`). |
| `data_attributes` | `GET /data_attributes` (use `model=contact` and `model=company` to get the two attribute sets) | Account-level; describes custom-attribute schemas on contacts/companies. |
| `tickets` | `POST /tickets/search` (there is **no** `GET /tickets` list endpoint — see quirk below), `GET /tickets/{id}` (detail) | Account-level. |
| `ticket_types` | `GET /ticket_types` | Account-level. |
| `activity_logs` | `GET /admins/activity_logs` | Account-level; logs admin actions across the workspace. |

### Quirk: no `GET /tickets` list endpoint

Unlike every other object here, Intercom's Tickets API has **no plain list
endpoint**. `GET /tickets` does not exist in the OpenAPI spec (only
`POST /tickets` = create). To enumerate all tickets you must call
`POST /tickets/search` with a broad, always-true filter (e.g.
`created_at > 0`), exactly as Airbyte does. This makes `tickets` effectively
"search-only" even for full-refresh reads.

---

## **Object Schema**

Schemas are **static** and documented per-endpoint (no dynamic schema
endpoint for these objects — `data_attributes` is the closest thing, and it
only describes **custom attributes**, not the full fixed schema). All list
responses are wrapped in an envelope containing `type`, the named result
array, and (for most objects) a `pages` cursor object and `total_count`.
Field lists below were extracted and cross-checked against Intercom's
official OpenAPI description (v2.16).

### `contacts` — `GET /contacts` → `{"type":"list","data":[...],"total_count":N,"pages":{...}}`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** Intercom-assigned. |
| `external_id` | string, nullable | Client-provided identifier. |
| `workspace_id` | string | Workspace the contact belongs to. |
| `role` | string | `user` or `lead`. |
| `email` | string | |
| `email_domain` | string | |
| `phone` | string, nullable | |
| `name` | string, nullable | |
| `owner_id` | string, nullable | Admin assigned account ownership. |
| `has_hard_bounced` | boolean | |
| `marked_email_as_spam` | boolean | |
| `unsubscribed_from_emails` | boolean | |
| `created_at` | integer (unix ts) | |
| `updated_at` | integer (unix ts) | **Recommended cursor field.** |
| `signed_up_at` | integer (unix ts), nullable | |
| `last_seen_at` | integer (unix ts), nullable | |
| `last_replied_at` | integer (unix ts), nullable | |
| `last_contacted_at` | integer (unix ts), nullable | |
| `last_email_opened_at` | integer (unix ts), nullable | |
| `last_email_clicked_at` | integer (unix ts), nullable | |
| `language_override` | string, nullable | |
| `browser` / `browser_version` / `browser_language` | string, nullable | |
| `os` | string, nullable | |
| `android_app_name` / `android_app_version` / `android_device` / `android_os_version` / `android_sdk_version` | string, nullable | |
| `android_last_seen_at` | integer (unix ts), nullable | |
| `ios_app_name` / `ios_app_version` / `ios_device` / `ios_os_version` / `ios_sdk_version` | string, nullable | |
| `ios_last_seen_at` | integer (unix ts), nullable | |
| `custom_attributes` | object (map) | Keys/types defined by the workspace's `data_attributes` (`model=contact`). |
| `avatar` | object, nullable | `{type, image_url}`. |
| `tags` | struct (`contact_tags`) | `{type:"list", data:[{id,type,url}]}`. |
| `notes` | struct (`contact_notes`) | Same list-wrapper shape. |
| `companies` | struct (`contact_companies`) | Same list-wrapper shape; ids of attached companies. |
| `location` | struct (`contact_location`) | `{country, region, city, country_code, continent_code}`. |
| `social_profiles` | struct (`contact_social_profiles`) | List-wrapper of `{name, url}`. |
| `merge_history` | array\<object\>, nullable | Only present when `include_merge_history=true`; contacts merged into this one. |

**Primary key:** `id`.

### `companies` — `POST /companies/list` → `{"type":"list","data":[...],"total_count":N,"pages":{...}}`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** Intercom-assigned. |
| `company_id` | string | Client/source-system-defined company id (distinct from `id`). |
| `name` | string | |
| `app_id` | string | Workspace code. |
| `plan` | object | `{type, id, name}`. |
| `remote_created_at` | integer (unix ts) | When the company was created in the source system. |
| `created_at` | integer (unix ts) | When added to Intercom. |
| `updated_at` | integer (unix ts) | **Recommended cursor field.** |
| `last_request_at` | integer (unix ts) | Last recorded request from the company. |
| `size` | integer | Employee count. |
| `website` | string | |
| `industry` | string | |
| `monthly_spend` | integer | |
| `session_count` | integer | |
| `user_count` | integer | Number of contacts associated with the company. |
| `custom_attributes` | object (map) | Per `data_attributes` (`model=company`). |
| `tags` | object | List-wrapper of tag references. |
| `segments` | object | List-wrapper of segment references. |
| `notes` | object | List-wrapper of note references. |

**Primary key:** `id`.

### `conversations` — `GET /conversations` → `{"type":"conversation.list","conversations":[...],"total_count":N,"pages":{...}}`

The **list** response items (`conversation_list_item`) omit the
`conversation_parts` array present on the **detail** response
(`GET /conversations/{id}`) — see the "conversation_parts" quirk below.

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** |
| `title` | string, nullable | |
| `created_at` | integer (unix ts) | |
| `updated_at` | integer (unix ts) | **Recommended cursor field.** |
| `waiting_since` | integer (unix ts), nullable | Time customer started waiting for a reply. |
| `snoozed_until` | integer (unix ts), nullable | |
| `open` | boolean | |
| `state` | string | `open`, `closed`, or `snoozed`. |
| `read` | boolean | |
| `priority` | string | `none`, `low`, `medium`, `high`, `urgent`. |
| `admin_assignee_id` | integer | `0` = unassigned. |
| `team_assignee_id` | integer | `0` = unassigned. |
| `company` | struct (`company`), nullable | Associated company (subset of the `companies` schema). |
| `tags` | struct | List-wrapper of tag references. |
| `conversation_rating` | struct | `{rating, remark, created_at, contact, teammate}`. |
| `source` | struct (`conversation_source`) | Origin message: `{type, id, delivered_as, subject, body, author, attachments, url}`. |
| `contacts` | struct (`conversation_contacts`) | List-wrapper of contact references. |
| `teammates` | struct (`conversation_teammates`) | List-wrapper of admin references. |
| `custom_attributes` | object (map) | Conversation-level custom data attributes. |
| `first_contact_reply` | struct, nullable | `{created_at, type, url}`. |
| `sla_applied` | struct, nullable | SLA name/status. |
| `statistics` | struct (`conversation_statistics`) | Response-time metrics (`time_to_assignment`, `time_to_first_close`, etc.). |
| `linked_objects` | struct | Linked tickets/other conversations. |
| `ai_agent_participated` | boolean | |
| `ai_agent` | object, nullable | AI agent participation summary. |
| `sales_agent_participated` | boolean | |
| `sales_agent` | object, nullable | |
| `channel` | object, nullable | `{initiated_via, current}` channel info. |
| `external_references` | array\<object\> | Links to records in an external helpdesk/CRM. |
| `monitor_evaluations` | array\<object\> | Only when `include_monitors=true`. |
| `scorecards` | array\<object\> | Only when `include_scorecards=true`. |
| `conversation_parts` | struct (`conversation_parts`) | **Detail-only** (`GET /conversations/{id}`); absent from list responses. |

**Primary key:** `id`.

### `conversation_parts` — nested array inside `GET /conversations/{conversation_id}` → `conversation_parts.conversation_parts[]`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key** (unique within its parent conversation). |
| `part_type` | string | e.g. `comment`, `note`, `assignment`, `close`, `open`, `snoozed`. |
| `body` | string, nullable | HTML message body. |
| `created_at` | integer (unix ts) | |
| `updated_at` | integer (unix ts) | **Recommended cursor field** (falls back to `created_at` for pure-append use — see ingestion type below). |
| `notified_at` | integer (unix ts) | |
| `assigned_to` | struct (`reference`), nullable | Admin assigned by this part. |
| `author` | struct (`conversation_part_author`) | `{type, id, name, email}`. |
| `attachments` | array\<object\> | `{name, url, content_type, filesize, width, height}`. |
| `external_id` | string, nullable | |
| `redacted` | boolean | |
| `email_message_metadata` | struct, nullable | |
| `metadata` | struct, nullable | |
| `state` | string | Conversation state at the time this part was created. |
| `tags` | array\<object\>, nullable | |
| `event_details` | struct, nullable | |
| `app_package_code` | string, nullable | Non-null only for API-created parts. |
| `conversation_id` | string | **Not a native field** — the connector must inject the parent `conversation_id` while flattening, since parts have no back-reference of their own. |

**Primary key:** composite `(conversation_id, id)` (native `id` uniqueness is
only guaranteed within a conversation).

### `admins` — `GET /admins` → `{"type":"list","admins":[...]}`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** |
| `name` | string | |
| `email` | string | |
| `job_title` | string | |
| `away_mode_enabled` | boolean | |
| `away_mode_reassign` | boolean | |
| `away_status_reason_id` | integer, nullable | |
| `has_inbox_seat` | boolean | |
| `team_ids` | array\<integer\> | |
| `avatar` | string (uri), nullable | Only populated when `display_avatar=true`. |
| `team_priority_level` | struct | `{team_ids? , ...}` priority ordering. |
| `role` | object, nullable | Assigned role, if any. |

**Primary key:** `id`.

### `teams` — `GET /teams` → `{"type":"list","teams":[...]}`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** |
| `name` | string | |
| `admin_ids` | array\<integer\> | Member admin ids. |
| `admin_priority_level` | struct | Priority ordering used for round-robin assignment. |
| `assignment_limit` | integer, nullable | Only present when `distribution_method` is limit-based. |
| `distribution_method` | string, nullable | How assignments are distributed. |

**Primary key:** `id`.

### `tags` — `GET /tags` → `{"type":"list","data":[...]}`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** |
| `name` | string | |
| `applied_at` | integer (unix ts), nullable | Only present when returned as part of a tagging operation, not on plain list. |
| `applied_by` | object, nullable | Same caveat as `applied_at`. |

**Primary key:** `id`.

### `segments` — `GET /segments` → `{"type":"list","segments":[...],"pages":{}}`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** |
| `name` | string | |
| `created_at` | integer (unix ts) | |
| `updated_at` | integer (unix ts) | **Recommended cursor field** (segment reads are still recommended as periodic full refresh — see ingestion type). |
| `person_type` | string | `contact` (lead) or `user`. |
| `count` | integer, nullable | Member count; only present with `include_count=true`. |

**Primary key:** `id`.

### `articles` — `GET /articles` → `{"type":"list","data":[...],"total_count":N,"pages":{...}}`

| Field | API type | Notes |
|-------|----------|-------|
| `type` | string | Always `article`. |
| `id` | string | **Primary key.** |
| `workspace_id` | string | |
| `title` | string | Default-language title for multilingual articles. |
| `description` | string, nullable | |
| `body` | string, nullable | HTML. |
| `body_markdown` | string, nullable | |
| `author_id` | integer | |
| `state` | string | `published` or `draft`. |
| `created_at` | integer (unix ts) | |
| `updated_at` | integer (unix ts) | **Recommended cursor field.** List is sorted `updated_at` descending by default. |
| `has_unpublished_changes` | boolean | |
| `draft_updated_at` | integer (unix ts), nullable | |
| `url` | string, nullable | |
| `parent_ids` | array\<integer\> | Ids of parent `help_center_collections`; empty if the article stands alone. |
| `ai_chatbot_availability` / `ai_copilot_availability` / `ai_sales_agent_availability` | boolean | |
| `created_by_id` / `updated_by_id` | integer, nullable | |
| `exclude_from_article_suggestions` | boolean | |
| `help_center_audience` | string, nullable | `everyone` or `restricted`. |
| `scheduled_publish_at` / `scheduled_unpublish_at` | integer (unix ts), nullable | |
| `default_locale` | string | Only present for multilingual help centers. |
| `translated_content` | struct, nullable | Per-locale title/body/description map. |
| `tags` | struct | List-wrapper of tag references. |
| `statistics` | struct, nullable | View/reaction counters. |

**Primary key:** `id`.

### `help_center_collections` — `GET /help_center/collections` → `{"type":"list","data":[...],"total_count":N,"pages":{...}}`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** |
| `workspace_id` | string | |
| `name` | string | |
| `description` | string, nullable | |
| `created_at` | integer (unix ts) | |
| `updated_at` | integer (unix ts) | **Recommended cursor field.** List is sorted `updated_at` descending by default. |
| `url` | string, nullable | |
| `icon` | string, nullable | |
| `order` | integer | Sibling ordering. |
| `default_locale` | string | Only present for multilingual help centers. |
| `translated_content` | struct, nullable | |
| `parent_id` | string, nullable | Null = top-level collection. |
| `help_center_id` | integer, nullable | Parent help center. |

**Primary key:** `id`.

### `data_attributes` — `GET /data_attributes?model={contact\|company}` → `{"type":"list","data":[...]}`

| Field | API type | Notes |
|-------|----------|-------|
| `type` | string | Always `data_attribute`. |
| `id` | integer | **Primary key.** Only populated for custom attributes; standard/default attributes may not have a stable numeric id. |
| `model` | string | `contact` or `company` — which object this attribute describes. |
| `name` | string | |
| `full_name` | string | |
| `label` | string | UI display name. |
| `description` | string | |
| `data_type` | string | e.g. `string`, `integer`, `float`, `boolean`, `date`. |
| `options` | array\<string\> | Enum options, if applicable. |
| `api_writable` / `messenger_writable` / `ui_writable` | boolean | |
| `custom` | boolean | `true` = customer-defined attribute (CDA). |
| `archived` | boolean | Only meaningful for CDAs. |
| `created_at` / `updated_at` | integer (unix ts) | |
| `admin_id` | string | Creator; only applicable to CDAs. |

**Primary key:** composite `(model, full_name)`. `id` is **not** usable as a
key: it is only populated for customer-defined attributes, so a workspace with
only built-in attributes collapses every row to a single null-id key per model.
`full_name` is always present and is unique within a model, and `model` is
injected by the connector from the request parameter — ids are not guaranteed
globally unique across the `contact`/`company` models either. Verified against
a live workspace during record-mode validation.

> Note: conversation-level attributes were **removed** from this endpoint;
> `model=conversation` now returns HTTP 422. Use `GET /conversations/attributes`
> instead if conversation custom attributes are ever added to scope
> (deferred — see below).

### `tickets` — `POST /tickets/search` → `{"type":"ticket.list","tickets":[...],"total_count":N,"pages":{...}}`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** |
| `ticket_id` | string | Human-facing id shown in Inbox/Messenger UI — **do not** use for API lookups. |
| `category` | string | e.g. `Customer`, `Back-office`, `Tracker`. |
| `ticket_attributes` | struct | Map of custom ticket attributes (schema defined per `ticket_type`). |
| `ticket_state` | struct | `{id, category, internal_label, external_label}`. |
| `ticket_type` | struct | Embedded `ticket_type` summary (see below). |
| `contacts` | struct | List-wrapper of contact references. |
| `admin_assignee_id` | integer | `0` = unassigned. |
| `team_assignee_id` | integer | `0` = unassigned. |
| `created_at` | integer (unix ts) | |
| `updated_at` | integer (unix ts) | **Recommended cursor field.** |
| `open` | boolean | |
| `snoozed_until` | integer (unix ts), nullable | |
| `linked_objects` | struct | Linked conversations/tickets. |
| `ticket_parts` | struct | List-wrapper of ticket comment/event parts (analogous to `conversation_parts`, nested only). |
| `is_shared` | boolean | |
| `previous_ticket_state_id` | string, nullable | |

**Primary key:** `id`.

### `ticket_types` — `GET /ticket_types` → `{"type":"list","data":[...]}`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** |
| `type` | string | Always `ticket_type`. |
| `category` | string | |
| `name` | string | |
| `description` | string | |
| `icon` | string | |
| `workspace_id` | string | |
| `ticket_type_attributes` | struct | List of attribute definitions (`ticket_type_attribute_list`). |
| `ticket_states` | object | List of ticket states configured for this type. |
| `archived` | boolean | |
| `created_at` / `updated_at` | integer (unix ts) | **`updated_at`** recommended cursor for change detection (see ingestion-type caveat below — no filter param exists). |

**Primary key:** `id`.

### `activity_logs` — `GET /admins/activity_logs` → `{"type":"list","activity_logs":[...],"pages":{...}}`

| Field | API type | Notes |
|-------|----------|-------|
| `id` | string | **Primary key.** |
| `performed_by` | object | `{type, id, email, ip}` of the admin who performed the activity. |
| `metadata` | struct (`activity_log_metadata`) | Action-specific payload (varies by `activity_type`). |
| `created_at` | integer (unix ts) | **Recommended cursor field**, also the required request-filter field. |
| `activity_type` | string | e.g. `admin_login`, `admin_assignment_rule_updated`, `team_created`. Enumerable via `GET /admins/activity_log_event_types`. |
| `activity_description` | string | Human-readable summary. |

**Primary key:** `id`.

---

## **Get Object Primary Keys**

Primary keys are **static** (no API to fetch them; derived from the
documented identity fields above):

| Table | Primary key |
|-------|-------------|
| `contacts` | `id` |
| `companies` | `id` |
| `conversations` | `id` |
| `conversation_parts` | composite `(conversation_id, id)` |
| `admins` | `id` |
| `teams` | `id` |
| `tags` | `id` |
| `segments` | `id` |
| `articles` | `id` |
| `help_center_collections` | `id` |
| `data_attributes` | composite `(model, full_name)` — `id` is null for built-in attributes |
| `tickets` | `id` |
| `ticket_types` | `id` |
| `activity_logs` | `id` |

---

## **Object's ingestion type**

Four types: `cdc`, `cdc_with_deletes`, `snapshot`, `append`.

| Table | Ingestion type | Cursor field | Justification |
|-------|----------------|--------------|----------------|
| `contacts` | `cdc` | `updated_at` | Search API supports `updated_at >` filtering with true upsert semantics. No dedicated hard-delete feed — archived contacts are excluded from list/search results entirely rather than flagged, so deletes cannot be reliably detected incrementally; a periodic full snapshot is recommended to reconcile removals. |
| `companies` | `cdc` | `updated_at` | Companies do **not** have a server-side `updated_at` filter on the List endpoint (Airbyte performs **client-side** filtering: pull all companies via `POST /companies/list`/Scroll and discard those with `updated_at` below the cursor). No delete feed exists either — treat as `cdc`, plan periodic full refresh for reconciliation. |
| `conversations` | `cdc_with_deletes` | `updated_at` | `POST /conversations/search` supports `updated_at >` filtering with upsert semantics, **and** `GET /conversations/deleted` returns a dedicated list of deleted conversation ids for delete propagation. |
| `conversation_parts` | `append` | `created_at` (fallback; no independent `updated_at` filter available) | Parts are immutable once created (aside from rare redaction) and are only obtainable by re-fetching their parent conversation detail; there is no standalone incremental endpoint, so the connector's incremental strategy is really "re-fetch conversations whose `updated_at` moved, then re-emit/replace all of that conversation's parts." Classified `append` at the parts level because each part row, once emitted, is not expected to be revisited except via a full conversation re-read. |
| `admins` | `snapshot` | — | No `updated_at`/cursor field and no filter parameters; low cardinality, cheap to fully re-read each run. |
| `teams` | `snapshot` | — | Same as `admins` — no cursor, no filters, small cardinality. |
| `tags` | `snapshot` | — | No `created_at`/`updated_at` fields at all on the tag object; must be fully re-read. |
| `segments` | `snapshot` | `updated_at` (available on the object but **not** a supported request filter) | No `since`/`updated_at` query parameter exists on `GET /segments`; the field is present in the response for observability only. Small cardinality makes full refresh cheap. |
| `articles` | `cdc` | `updated_at` | No `since_updated_at` filter param is documented on `GET /articles`, but the list is **deterministically sorted `updated_at` descending**, so the connector can page from the top and stop once it reaches records whose `updated_at` is at/below the last-seen cursor (early termination), giving effectively incremental behavior without a query-side filter. No delete feed — reconcile via periodic full refresh. |
| `help_center_collections` | `cdc` | `updated_at` | Same "sorted-descending, no filter param" pattern as `articles`. No delete feed. |
| `data_attributes` | `snapshot` | `updated_at` (present, not filterable) | Schema/metadata object; low cardinality (dozens to low hundreds of attributes), cheap full refresh; no request-side filter exists. |
| `tickets` | `cdc` | `updated_at` | `POST /tickets/search` supports `updated_at >` filtering with upsert semantics, matching Airbyte's incremental classification. No documented delete-id feed analogous to `conversations/deleted`, so `cdc` (not `cdc_with_deletes`); reconcile deletes via periodic full search sweep. |
| `ticket_types` | `snapshot` | `updated_at` (present, not filterable) | No request-side filter on `GET /ticket_types`; low cardinality (ticket types are a small, admin-curated set), cheap full refresh. |
| `activity_logs` | `append` | `created_at` | `created_at_after`/`created_at_before` are true request-side filters and activities are immutable, append-only log entries — never updated after creation. |

---

## **Read API for Data Retrieval**

### Methods

Most reads are **GET**. Two objects use **POST** because they require a
request body: `POST /companies/list` (list, not a search — body only carries
paging/order) and the three **Search API** endpoints
(`POST /contacts/search`, `POST /conversations/search`, `POST /tickets/search`),
which accept a structured filter/query body (see below).

### Pagination — two distinct mechanisms

**1) Cursor pagination (`starting_after`)** — used by `GET /contacts`,
`GET /conversations`, the three Search APIs, `GET /articles`,
`GET /help_center/collections`, and `GET /admins/activity_logs`:

- Request: `?per_page=<n>&starting_after=<cursor>` (List APIs, query string) or
  `{"pagination": {"per_page": <n>, "starting_after": "<cursor>"}}` (Search
  APIs, request body).
- Response includes a `pages` object:
  ```json
  {
    "type": "pages",
    "page": 1,
    "per_page": 50,
    "total_pages": 13,
    "next": { "per_page": 50, "starting_after": "<opaque_cursor>" }
  }
  ```
- Stop when `pages.next` is absent/null.
- `per_page` default is **20** (List APIs) or **50** (Search APIs, per current
  docs) with a documented cap of **150** across List/Search APIs generally;
  Contacts List defaults to 15/50 depending on version — the connector should
  always **explicitly set** `per_page` (recommend the max, 150, where
  accepted) rather than rely on defaults.

**2) Classic page-number pagination (`page`)** — used by `POST /companies/list`
(`page`, `per_page`, capped at **10,000 total companies** reachable this way)
and `GET /conversations/deleted` (`page`, `per_page`, `order`).

**3) Scroll API (`scroll_param`)** — used **only** by `GET /companies/scroll`,
for iterating beyond the 10,000-company cap of the List endpoint:

- First call: `GET /companies/scroll` (no params).
- Response includes `scroll_param`; pass it as
  `GET /companies/scroll?scroll_param=<value>` for each subsequent page.
- Constraints: **only one scroll may be open per app at a time** (a second
  concurrent scroll errors); an idle scroll **expires after 1 minute** and
  must be restarted from the beginning; reaching the end returns an empty
  `data` array and an expired `scroll_param`; network errors mid-scroll
  (HTTP 500, "Request failed due to an internal network error...") also
  require a full restart — **partial resume is not possible**.

**4) Unpaginated (single response)** — `GET /admins`, `GET /teams`,
`GET /tags`, `GET /segments`, `GET /data_attributes`, `GET /ticket_types`
return the complete list in one call with no `pages`/cursor at all (small,
admin-curated object sets).

> Quirk resolved: current stable Intercom API (2.x) implements the **Scroll
> API only for `companies`**, not `contacts`. A `GET /contacts/scroll`
> endpoint existed for the legacy "leads" object in API version `1.3` and no
> longer appears in the current OpenAPI description; contacts at scale should
> instead be read via `GET /contacts` cursor pagination (`starting_after`) or
> `POST /contacts/search`, both of which are uncapped.

### Incremental filters — Search API query semantics

`POST /contacts/search`, `POST /conversations/search`, and
`POST /tickets/search` share one generic request shape:

```json
{
  "query": {
    "operator": "AND",
    "value": [
      { "field": "updated_at", "operator": ">", "value": "<cursor_unix_ts>" }
    ]
  },
  "pagination": { "per_page": 150 }
}
```

- Single-filter shorthand: `{"field": "...", "operator": "...", "value": "..."}`.
- Multi-filter: `{"operator": "AND"|"OR", "value": [ ...filters or nested groups... ]}`,
  max **2 levels of nesting** and max **15 filters per AND/OR group**.
- Supported operators: `=`, `!=`, `IN`, `NIN`, `<`, `>`, `~` (contains),
  `!~` (not contains), `^` (starts with), `$` (ends with). `=`/`!=` are
  **not** valid for `created_at`.
- **Timestamp day-bucketing quirk (Contacts Search only):** all timestamp
  filters (`created_at`, `updated_at`, etc.) are evaluated at **UTC calendar
  day** granularity, not exact second — e.g. `updated_at > 1577869200` (Jan 1
  2020 09:00 UTC) is silently normalized to `> 1577836800` (Jan 1 2020 00:00
  UTC) and therefore returns everything from Jan 2 onward. The cursor value
  itself (as returned in the record) is still the exact second, so **this
  only affects what you filter on, not what gets stored** — but it means the
  connector's read window boundary should be treated as day-grained for
  contacts specifically (this quirk is documented only for the Contacts
  Search API; Conversations/Tickets Search do not document the same
  day-bucketing behavior).
- **Merged contacts** are excluded from both list and search results the
  moment they're merged (`POST /contacts/merge`) — only the surviving target
  contact remains queryable.
- **Contact creation delay:** a just-created contact may not be immediately
  searchable (documented delay of "a few minutes"); rely on webhooks for
  near-real-time needs, not tight polling.

### Deletes

| Table | Delete mechanism |
|-------|------------------|
| `conversations` | `GET /conversations/deleted?page=&per_page=&order=` returns **ids only** of deleted conversations (page-number pagination, default 20/page). The connector should diff/tombstone by these ids. |
| `contacts`, `companies`, `tickets`, `articles`, `help_center_collections`, `data_attributes`, `ticket_types`, `admins`, `teams`, `tags`, `segments` | **No dedicated delete-id feed.** Archived/removed records simply stop appearing in list/search results. Reconcile via periodic full-table snapshot/anti-join rather than a delete API. |
| `conversation_parts`, `activity_logs` | Not applicable — append-only, immutable event data; there is no update or delete concept. |

### Example request + response — `contacts` (incremental, Search API)

```bash
curl --request POST \
  --url 'https://api.intercom.io/contacts/search' \
  --header 'Authorization: Bearer <ACCESS_TOKEN>' \
  --header 'Accept: application/json' \
  --header 'Content-Type: application/json' \
  --header 'Intercom-Version: 2.16' \
  --data '{
    "query": {"field": "updated_at", "operator": ">", "value": "1735689600"},
    "pagination": {"per_page": 150}
  }'
```

```json
{
  "type": "list",
  "data": [
    {
      "type": "contact",
      "id": "66cbfa1c8b1234abcd567890",
      "external_id": "cust-4821",
      "role": "user",
      "email": "jane@example.com",
      "name": "Jane Doe",
      "created_at": 1735600000,
      "updated_at": 1735700000,
      "custom_attributes": {"plan": "enterprise"},
      "tags": {"type": "list", "data": []}
    }
  ],
  "total_count": 1,
  "pages": {"type": "pages", "page": 1, "per_page": 150, "total_pages": 1, "next": null}
}
```

### Example request + response — `conversations` (detail, includes `conversation_parts`)

```bash
curl --request GET \
  --url 'https://api.intercom.io/conversations/193' \
  --header 'Authorization: Bearer <ACCESS_TOKEN>' \
  --header 'Accept: application/json' \
  --header 'Intercom-Version: 2.16'
```

```json
{
  "type": "conversation",
  "id": "193",
  "created_at": 1734537460,
  "updated_at": 1734538000,
  "open": true,
  "state": "open",
  "conversation_parts": {
    "type": "conversation_part.list",
    "conversation_parts": [
      {
        "type": "conversation_part",
        "id": "10112",
        "part_type": "comment",
        "body": "<p>Thanks for reaching out!</p>",
        "created_at": 1734537999,
        "updated_at": 1734537999,
        "author": {"type": "admin", "id": "991267459", "name": "Ciaran Lee"}
      }
    ],
    "total_count": 1
  }
}
```

> Note: **conversation_parts are hard-capped at 500 per conversation** — if a
> conversation has more, only the 500 most recent parts are returned, with no
> way to page to older ones via this endpoint.

### Example request + response — `companies` (Scroll API)

```bash
curl --request GET \
  --url 'https://api.intercom.io/companies/scroll' \
  --header 'Authorization: Bearer <ACCESS_TOKEN>' \
  --header 'Accept: application/json' \
  --header 'Intercom-Version: 2.16'
```

```json
{
  "type": "list",
  "data": [
    {
      "type": "company",
      "id": "6762f0971bb69f9f2193bb2b",
      "company_id": "remote_companies_scroll_2",
      "app_id": "abc123",
      "name": "Acme Corp",
      "remote_created_at": 1734537367,
      "created_at": 1734537367,
      "updated_at": 1734537367
    }
  ],
  "scroll_param": "60f2b3...opaque...",
  "total_count": 1,
  "pages": {"type": "pages"}
}
```

### Example request + response — `tickets` (Search API, full-refresh idiom)

```bash
curl --request POST \
  --url 'https://api.intercom.io/tickets/search' \
  --header 'Authorization: Bearer <ACCESS_TOKEN>' \
  --header 'Accept: application/json' \
  --header 'Content-Type: application/json' \
  --header 'Intercom-Version: 2.16' \
  --data '{
    "query": {"field": "created_at", "operator": ">", "value": "0"},
    "pagination": {"per_page": 150}
  }'
```

```json
{
  "type": "ticket.list",
  "tickets": [
    {
      "type": "ticket",
      "id": "9871",
      "ticket_id": "42",
      "category": "Customer",
      "ticket_state": {"id": "1", "category": "in_progress", "internal_label": "In progress", "external_label": "In progress"},
      "ticket_type": {"id": "1", "name": "Bug Report"},
      "created_at": 1734000000,
      "updated_at": 1734100000,
      "open": true
    }
  ],
  "total_count": 1,
  "pages": {"type": "pages", "page": 1, "per_page": 150, "total_pages": 1, "next": null}
}
```

### Example request + response — `activity_logs`

```bash
curl --request GET \
  --url 'https://api.intercom.io/admins/activity_logs?created_at_after=1735689600&created_at_before=1735776000' \
  --header 'Authorization: Bearer <ACCESS_TOKEN>' \
  --header 'Accept: application/json' \
  --header 'Intercom-Version: 2.16'
```

```json
{
  "type": "list",
  "activity_logs": [
    {
      "id": "al_1",
      "performed_by": {"type": "admin", "id": "991267459", "email": "admin1@email.com", "ip": "1.2.3.4"},
      "created_at": 1735700000,
      "activity_type": "admin_login",
      "activity_description": "Ciaran Lee logged in"
    }
  ],
  "pages": {"type": "pages", "page": 1, "per_page": 50, "total_pages": 1}
}
```

`created_at_after` is **required** (must bound every request); the connector
should window this by day/week (mirroring Airbyte's default 30-day step) to
avoid overly wide, slow scans.

### Rate limits (must not be exceeded)

- Response headers on every call: `X-RateLimit-Limit`, `X-RateLimit-Remaining`,
  `X-RateLimit-Reset` (Unix timestamp of next reset). The connector should
  read `X-RateLimit-Remaining` and back off before it hits 0, and always
  honor HTTP `429` with exponential backoff.
- Limits are enforced in **rolling 10-second windows** (i.e., the per-minute
  figure is actually refilled continuously in 10-second increments, not a
  single once-a-minute bucket).
- Default/documented tiers (cross-referenced against Airbyte's connector
  defaults, which independently corroborate the same figures):
  - **1,000 requests/minute** — default for most apps (Intercom's generic
    published default; higher limits available on request from Intercom
    support).
  - **10,000 requests/minute** — typical ceiling Airbyte assumes for
    established/private apps (its default `api_rate_limit` budgets 9,500/min,
    i.e. 95% of this figure, to leave headroom).
  - **25,000 requests/minute** — hard workspace-level cap regardless of how
    many individual apps/tokens are calling in.
- The Scroll API additionally enforces **one open scroll per app** — a second
  concurrent scroll request errors immediately (not a rate-limit error, a
  conflict error), so the connector must serialize all Scroll usage.

---

## **Field Type Mapping**

| Intercom API type | Standard type | Notes |
|--------------------|---------------|-------|
| `string` | string | Ids, names, enums, URLs, HTML bodies. |
| `integer` (unix timestamp, seconds) | timestamp | `created_at`, `updated_at`, `signed_up_at`, `last_seen_at`, and all other `*_at` fields. Convert from epoch seconds. |
| `integer` (plain count/id) | integer | `size`, `session_count`, `user_count`, `admin_assignee_id`, numeric ids such as `data_attribute.id`, `admin.id`-as-int in some sub-objects. |
| `boolean` | boolean | `has_hard_bounced`, `open`, `read`, `archived`, `api_writable`, etc. |
| `object` | struct | Nested single objects: `plan`, `location`, `source`, `ticket_state`, `performed_by`. |
| `object` (list-wrapper, `{type:"list", data:[...]}`) | struct/array | Common pattern for embedded collections: `tags`, `companies`, `notes`, `contacts` (on conversation/ticket), `social_profiles`. Flatten to `array<struct>` using the inner `data`/named array. |
| `array<T>` | array\<T\> | `team_ids` (array\<integer\>), `parent_ids` (array\<integer\>), `attachments` (array\<struct\>), `external_references` (array\<struct\>). |
| `object` (dynamic keys) | map/struct | `custom_attributes` on contacts/companies/conversations/tickets — key set is workspace-defined per `data_attributes`; treat as a JSON/map column since shape is not fixed. |
| enum string | string (constrained) | `role` (`user`/`lead`), `state` (`open`/`closed`/`snoozed`), `priority` (`none`/`low`/`medium`/`high`/`urgent`), `data_type` on `data_attributes` (`string`/`integer`/`float`/`boolean`/`date`). |

Special behaviors and constraints:

- **Auto-generated ids**: all `id` fields are server-assigned opaque strings
  except `data_attribute.id`, which is a plain integer (and only stable for
  **custom** attributes — `custom=false` default attributes may lack one).
- **Composite-key objects**: `conversation_parts` (`(conversation_id, id)`)
  because `id` is only unique within its parent conversation, not globally.
- **Relationships**: `conversation.company.id` → `companies.id`;
  `conversation.contacts[].id` / `ticket.contacts[].id` → `contacts.id`;
  `article.parent_ids[]` → `help_center_collections.id`;
  `collection.parent_id` → `help_center_collections.id` (self-referential);
  `ticket.ticket_type.id` → `ticket_types.id`;
  `admin.team_ids[]` / `team.admin_ids[]` → cross-reference `admins`/`teams`.
  `data_attribute.model` (`contact`|`company`) qualifies which object's
  `custom_attributes` a given attribute definition describes.
- **Timestamps**: all are Unix epoch **seconds** (not milliseconds), UTC.
- **Enum-like categorical fields** without a closed OpenAPI `enum` (e.g.
  `activity_type`, `part_type`) are effectively open string sets that grow
  over time as Intercom ships new activity/part kinds — do not hard-code an
  exhaustive value list downstream.

---

## **Deferred Tables**

The following Intercom objects are supported by Airbyte and/or Fivetran and
are reasonable candidates for a future batch, but are out of scope here
because they either require a materially different fan-out pattern (nested
under yet another parent, e.g. per-conversation or per-list) or serve a
narrower/more specialized use case than the core CRM/support objects above:

| Deferred table | Endpoint | Why deferred |
|----------------|----------|---------------|
| `conversation_attributes` | `GET /conversations/attributes` | Schema-definition object for conversation-level custom attributes (analogous to `data_attributes` but conversation-specific — `data_attributes?model=conversation` was removed and now 422s). Low priority metadata table. |
| `company_segments` | `GET /companies/{company_id}/segments` | Nested per-company; Airbyte treats it as a substream of `companies` requiring one call per company (`O(companies)` fan-out). |
| `calls` | `GET /calls`, `POST /calls/search` | Telephony/voice feature, separate product surface (Intercom Phone), lower priority than core messaging objects. |
| `emails` | `GET /emails/{id}` | No list endpoint (retrieve-by-id only); not independently enumerable. |
| `events` | `POST /events` (write) / `GET /events/summaries` (aggregate only) | No general list/read API for raw event records — only a write endpoint and an aggregate summary; doesn't fit the read-table model well. |
| `subscription_types` | `GET /subscription_types` | Reference/config data (email subscription topics), rarely needed for analytics. |
| `notes` | `GET /contacts/{contact_id}/notes`, `GET /companies/{company_id}/notes` | Nested per-contact/per-company only; no account-level list endpoint. |
| `macros` | `GET /macros` | Agent-productivity config object, not customer/support data. |
| `news_items` / `newsfeeds` | `GET /news/news_items`, `GET /news/newsfeeds` | Product-announcement feature, niche relative to core support/CRM tables. |
| `custom_object_instances` | `GET /custom_object_instances/{type}` | Requires the workspace's custom-object type identifier as a path param; schema is fully workspace-defined (no generic field list possible). |
| `content_snippets` | `GET /content_snippets` | Help-center authoring aid, adjacent to `articles`; lower priority. |
| `data_connectors` | `GET /data_connectors` | Fin AI integration configuration, not end-customer data. |
| `office_hours_schedules` | `GET /office_hours_schedules` | Config/reference object for support scheduling. |
| `brands` | `GET /brands` | Multi-brand help center configuration, small reference table. |
| `audiences` | `GET /audiences` | Messenger targeting configuration, not a support/CRM record type. |

Adding any of these follows the same Bearer/`Intercom-Version`/JSON-envelope
pattern documented above; several (company_segments, notes) additionally
require the same per-parent fan-out pattern already used for
`conversation_parts`.

---

## Sources and References

| Source Type | URL | Accessed (UTC) | Confidence | What it confirmed |
|-------------|-----|----------------|------------|-------------------|
| Official OpenAPI spec | https://github.com/intercom/Intercom-OpenAPI (`descriptions/2.16/api.intercom.io.yaml`, fetched via raw.githubusercontent.com) | 2026-07-30 | Highest | Authoritative, machine-generated spec: every endpoint path/method, all request parameters, full response schemas (contact, company, conversation, conversation_part, admin, team, tag, segment, article, collection, data_attribute, ticket, ticket_type, activity_log), servers (US/EU/AU base URLs), `bearerAuth` security scheme, `Intercom-Version` enum (`1.0`–`2.16`), pagination schemas (`cursor_pages`, `starting_after_paging`), `search_request`/`single_filter_search_request` shapes and operators. Confirmed absence of `GET /tickets` and `GET /contacts/scroll` in the current stable spec. |
| Official Docs | https://developers.intercom.com/docs/references/rest-api/api.intercom.io | 2026-07-30 | Highest | REST API reference landing page / resource index (JS-rendered; content cross-verified via OpenAPI spec and search results instead of direct fetch). |
| Official Docs (search result excerpt) | https://developers.intercom.com/docs/references/2.11/rest-api/api.intercom.io/contacts/searchcontacts | 2026-07-30 | High | Search Contacts accepted-fields table, UTC-calendar-day timestamp bucketing quirk, merged-contact exclusion, contact-creation search delay, nested-filter limits (max 2 levels, 15 filters/group). |
| Official Docs (search result excerpt) | https://developers.intercom.com/docs/build-an-integration/learn-more/rest-apis/pagination-sorting-search | 2026-07-30 | High | List-API vs Search-API pagination parameter placement (query string vs. request body), default/max `per_page` values. |
| Official Docs (search result excerpt) | https://developers.intercom.com/docs/references/rest-api/errors/rate-limiting | 2026-07-30 | High | `X-RateLimit-Limit` / `X-RateLimit-Remaining` / `X-RateLimit-Reset` headers, 10-second rolling window behavior, 429 on exceed. |
| Community | https://community.intercom.com/api-webhooks-23/what-is-the-intercom-api-s-rate-limit-2052 | 2026-07-30 | Medium | Corroborated 1,000 requests/minute default figure and 10-second window distribution. |
| Airbyte | https://docs.airbyte.com/integrations/sources/intercom | 2026-07-30 | High | Canonical stream list used to scope this document (Activity Logs, Admins, Companies, Company Segments, Company/Contact Attributes, Contacts, Conversations, Conversation Parts, Segments, Tags, Teams, Tickets); per-stream cursor fields and primary keys; confirmed Companies/Company Segments require client-side incremental filtering; rate-limit tiers (1,000/10,000/25,000 per minute) and default `api_rate_limit=9500`; `lookback_window`, `activity_logs_time_step` (default 30 days), `num_workers` config semantics; "one scroll open per app" retry behavior. |
| Fivetran | https://fivetran.com/docs/connectors/applications/intercom | 2026-07-30 | Medium | Cross-reference for object prioritization (contacts, companies, conversations, admins, teams, tags as core objects) — page navigation confirmed via WebFetch but full schema/table detail required OpenAPI cross-check since content was JS-rendered. |

### Conflict resolution notes

- **Scroll API scope (contacts vs. companies)**: initial keyword search hits
  referenced a `GET /contacts/scroll` endpoint, matching the task prompt's
  assumption. Cross-checking the current OpenAPI spec (v2.16) shows **no**
  `/contacts/scroll` path — only `/companies/scroll`. The contacts-scroll
  references trace back to the legacy **v1.3 "leads"** API
  (`docs/references/1.3/rest-api/leads/iterating-over-all-leads`), which
  predates the unified Contacts model. Resolved in favor of the current
  stable OpenAPI spec (highest-confidence, machine-verified source): this
  document treats Scroll as **companies-only**, and documents `contacts` as
  scaling via ordinary cursor (`starting_after`) pagination and Search API
  instead.
- **Companies incremental filtering**: the official OpenAPI spec shows no
  `since_updated_at`-style query parameter on `POST /companies/list` or
  `GET /companies`. Airbyte's documented behavior (full read + client-side
  `updated_at` filtering) was taken as authoritative for how to actually
  implement incremental sync against this endpoint, since the official docs
  don't propose an alternative.
- **Rate limit numbers**: the generic official rate-limiting doc states a
  flat 1,000 requests/minute default; Airbyte's connector documentation
  states materially higher figures (10,000/min private apps, 25,000/min
  workspace cap) as its operating assumption. Both are presented in this
  document since they are not contradictory — 1,000/min is described
  everywhere as the **default/entry** tier, with higher tiers available for
  private/approved apps, matching Airbyte's stated defaults.
