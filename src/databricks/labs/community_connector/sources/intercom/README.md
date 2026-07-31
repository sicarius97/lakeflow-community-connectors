# Lakeflow Intercom Community Connector

This documentation provides setup instructions and reference information for the **Intercom** source connector.

The connector performs a **read-only** extract from the [Intercom REST API](https://developers.intercom.com/docs/references/rest-api/api.intercom.io) (API version `2.16`) into Databricks Unity Catalog Delta tables. It covers the core support and CRM surfaces — contacts, companies, conversations and their message parts, tickets, admin/team configuration, Help Center content, and the admin activity audit log — across **14 tables**, using incremental (CDC), append-only, and snapshot ingestion depending on what each Intercom endpoint supports.

Five of the tables are read in parallel across executors using server-side time-range filters; the rest are read sequentially because Intercom offers no request-side time filter for them.

## Prerequisites

- **An Intercom workspace** on a plan that includes API access. Ticket-related tables (`tickets`, `ticket_types`) additionally require the Tickets feature to be enabled on the workspace.
- **An Intercom access token** — either an app token generated in the [Intercom Developer Hub](https://app.intercom.com/a/developer-signup) or a personal access token. The token must be granted read permissions for the objects you intend to ingest (see [Getting an Intercom Access Token](#getting-an-intercom-access-token)).
- **Knowledge of your workspace's data-hosting region** (`us`, `eu`, or `au`). Intercom access tokens are region-scoped and the region **cannot** be derived from the token string — calling the wrong host returns `404` / "expired token" errors even when the token is perfectly valid. See [Selecting the Correct Region](#selecting-the-correct-region).
- **Network access** from the Databricks environment to the matching Intercom API host (`https://api.intercom.io`, `https://api.eu.intercom.io`, or `https://api.au.intercom.io`).
- A Databricks workspace where you can create a Unity Catalog connection and run a Lakeflow ingestion pipeline.

## Setup

### Required Connection Parameters

Provide the following parameters when creating the Unity Catalog connection:

| Parameter | Type | Required | Description | Example |
|-----------|------|----------|-------------|---------|
| `access_token` | string (secret) | **Yes** | Intercom access token, sent as `Authorization: Bearer <token>` on every request. Accepts a Developer Hub app token or a personal access token. The aliases `token` and `api_token` are also accepted. | `dG9rOmFiYzEyM...` |
| `region` | string | No | Data-hosting region of your Intercom workspace: `us` (default), `eu`, or `au`. Selects the API host. **Must be set explicitly for EU and AU workspaces** — it cannot be inferred from the token. An unrecognized value fails at connection time. | `eu` |
| `base_url` | string | No | Full API host override. Takes precedence over `region` when both are supplied. Use only if you need to point at a non-standard host. | `https://api.eu.intercom.io` |
| `api_version` | string | No | Value sent in the `Intercom-Version` header. Defaults to `2.16`, which is what the connector's schemas were built against. Leave unset unless you have a specific reason to pin an older version — the schemas may not match. | `2.16` |
| `per_page` | string | No | Page size used for all list and search calls. Defaults to `150`, which is also Intercom's documented maximum; values are clamped to the range `1`–`150`. The connector always sends this explicitly because Intercom's per-endpoint defaults vary (15/20/50). Two endpoints cap lower than 150 and the connector handles both: `POST /companies/list` rejects anything above `60` outright, so the request is clamped to 60; `GET /conversations/deleted` silently serves 60 regardless of what is asked for, so the delete feed paginates on the response's `pages` envelope rather than on page length. | `150` |

### Required Connection Option: `externalOptionsAllowList`

This connector supports table-specific options, so **`externalOptionsAllowList` is a required connection option**. Set it to the following comma-separated string so all supported options are passed through to the connector:

```
window_days,window_seconds,max_partitions_per_batch,max_pages,start_timestamp,lookback_seconds,max_records_per_batch,use_scroll,models
```

Any option omitted from this list is silently dropped before it reaches the connector. See [Special `table_configuration` options](#special-table_configuration-options) for what each one does.

### Getting an Intercom Access Token

The recommended path for a single-workspace ingestion pipeline is an **app access token** from the Developer Hub:

1. Sign in to Intercom as a workspace admin and open the [Developer Hub](https://app.intercom.com/a/developer-signup).
2. Create a new app (or open an existing one). Give it a name and select the workspace you want it installed into. Apps can only be installed into workspaces **in the same region** as the app.
3. Open **Configure → Authentication** in the app. Intercom issues an access token automatically when the app is created; copy it from this page. The token is also shown under **Test & Publish → Your Workspaces**.
4. Under the app's permissions/scopes, grant **read** access for the objects you plan to ingest. Standard scopes are usable immediately; extended scopes (which cover more sensitive data) require approval from Intercom. Map the tables you want to their scopes:
   - Contacts / companies → read users and companies
   - Conversations and conversation parts → read conversations
   - Tickets and ticket types → read tickets
   - Admins / teams / tags / segments / data attributes → read admins and workspace configuration
   - Articles / Help Center collections → read Help Center content
   - Activity logs → read admin activity (this is typically an extended scope)
5. Store the token in a Databricks secret and supply it as `access_token` on the connection.

As an alternative, a **personal access token** (Intercom **Settings → Developers → Personal Access Tokens**, or "Get an Access Token" in the Developer Hub dashboard) works identically and is convenient for testing. Personal tokens inherit the permissions of the admin who created them and stop working if that admin loses access to the workspace, so an app token is preferable for production pipelines.

> The connector never runs an interactive OAuth flow. You paste a token; there is no `client_id` / `client_secret` and no browser sign-in.

### Selecting the Correct Region

Intercom hosts workspaces in one of three regions, and **tokens only work against the host for their own region**:

| `region` value | API host | Notes |
|----------------|----------|-------|
| `us` (default) | `https://api.intercom.io` | Default for all workspaces unless regional hosting was selected. |
| `eu` | `https://api.eu.intercom.io` | EU (Dublin) hosted workspaces. |
| `au` | `https://api.au.intercom.io` | Australia (Sydney) hosted workspaces. |

The region is not encoded in the token, so the connector cannot detect it. To find yours, log in to Intercom and look at the URL of your workspace:

- `app.intercom.com` → `us`
- `app.eu.intercom.com` → `eu`
- `app.au.intercom.com` → `au`

If you leave `region` unset on an EU or AU workspace, every request goes to the US host and fails with `404` or an expired/invalid token error — a misleading symptom that looks like an authentication problem but is actually a routing problem.

### Create a Unity Catalog Connection

A Unity Catalog connection for this connector can be created in two ways via the UI:

1. Follow the Lakeflow Community Connector UI flow from the "Add Data" page.
2. Select any existing Lakeflow Community Connector connection for this source, or create a new one, supplying `access_token` and (for EU/AU workspaces) `region`.
3. Set `externalOptionsAllowList` to the full comma-separated list given in [Required Connection Option](#required-connection-option-externaloptionsallowlist).

The connection can also be created using the standard Unity Catalog API or the `community-connector` CLI.

## Supported Objects

The table list is **static** — Intercom exposes no resource-discovery endpoint. All 14 tables below are always available; use the exact lowercase names shown as `source_table`.

| `source_table` | Backing endpoint | Ingestion Type | Primary Key | Cursor Field | Partitioned Reads |
|----------------|------------------|----------------|-------------|--------------|-------------------|
| `contacts` | `POST /contacts/search` | `cdc` | `id` | `updated_at` | Yes |
| `companies` | `POST /companies/list` (or `GET /companies/scroll`) | `cdc` | `id` | `updated_at` (client-side) | No |
| `conversations` | `POST /conversations/search` | `cdc_with_deletes` | `id` | `updated_at` | Yes |
| `conversation_parts` | `GET /conversations/{id}` (nested) | `append` | `conversation_id`, `id` | `created_at` | Yes |
| `admins` | `GET /admins` | `snapshot` | `id` | — | No |
| `teams` | `GET /teams` | `snapshot` | `id` | — | No |
| `tags` | `GET /tags` | `snapshot` | `id` | — | No |
| `segments` | `GET /segments` | `snapshot` | `id` | — | No |
| `articles` | `GET /articles` | `cdc` | `id` | `updated_at` (client-side) | No |
| `help_center_collections` | `GET /help_center/collections` | `cdc` | `id` | `updated_at` (client-side) | No |
| `data_attributes` | `GET /data_attributes?model=…` | `snapshot` | `model`, `full_name` | — | No |
| `tickets` | `POST /tickets/search` | `cdc` | `id` | `updated_at` | Yes |
| `ticket_types` | `GET /ticket_types` | `snapshot` | `id` | — | No |
| `activity_logs` | `GET /admins/activity_logs` | `append` | `id` | `created_at` | Yes |

### Ingestion modes explained

- **`cdc`** — incremental upsert on the primary key. Each run reads only records whose cursor advanced past the saved watermark and merges them into the destination.
- **`cdc_with_deletes`** — the same, plus tombstones. Only `conversations` supports this: `GET /conversations/deleted` returns the ids of deleted conversations, which the connector emits so deleted rows are removed from the destination. The delete feed accepts no time filter, so it is drained in full once per trigger.
- **`append`** — records are immutable and appended, never updated. `conversation_parts` and `activity_logs` use this. Append-only tables do **not** support the `scd_type` option.
- **`snapshot`** — small, admin-curated reference tables with no usable cursor. They are re-read in full on every run and overwrite the destination, so deletions in Intercom are reflected naturally.

### Incremental sync behavior

Three different incremental strategies are in play, driven entirely by what each Intercom endpoint supports:

1. **Server-side range filters** (`contacts`, `conversations`, `tickets`, `activity_logs`, and `conversation_parts` riding on the conversations window). The connector sends an explicit `updated_at > since AND updated_at < until` filter (or `created_at_after` / `created_at_before` for activity logs), so the API returns only the records in the window. These are the tables that can be split into parallel time-window partitions.
2. **Descending-sort early termination** (`articles`, `help_center_collections`). Neither endpoint accepts a `since` parameter, but both return results sorted `updated_at` descending, so the connector pages from the top and stops once an entire page falls at or below the saved watermark.
3. **Full scan with client-side filtering** (`companies`). Intercom exposes no modified-since filter on the Companies endpoints and does not order the list by `updated_at`, so the whole collection must be drained each run and the cursor applied per record. Expect company syncs to cost roughly the same number of API calls whether or not anything changed.

Every run stamps an upper-bound timestamp at startup and never returns a cursor beyond it. That is what lets a `Trigger.AvailableNow` run converge and terminate; records modified after the run started are picked up by the next trigger.

On the **first run**, tables with no saved watermark backfill their entire history. Set the `start_timestamp` table option to cap how far back the backfill reaches (see below).

### Partitioned reads

`contacts`, `conversations`, `conversation_parts`, `tickets`, and `activity_logs` are split into parallel time-window partitions read concurrently across Spark executors. One partition covers `window_days` of cursor time (default 7 days), and a single micro-batch covers at most `window_days × max_partitions_per_batch` (default 7 × 16 = 112 days). If the range to cover needs more partitions than `max_partitions_per_batch` allows, the windows are widened rather than dropped, so full coverage of the range is always preserved.

The other nine tables intentionally do **not** partition. They have either no request-side filter at all (the small snapshot tables) or only client-side filtering (`companies`, `articles`, `help_center_collections`); splitting those into windows would make every executor full-scan the whole collection, multiplying total API calls by the partition count for no benefit.

### Schema highlights

Schemas are static and preserve Intercom's nested JSON rather than flattening it.

- **Timestamps are Unix epoch seconds stored as `BIGINT`.** Every `*_at` field (`created_at`, `updated_at`, `signed_up_at`, `last_seen_at`, …) is passed through as a raw integer, not converted to `TIMESTAMP`. Cast downstream with `CAST(from_unixtime(updated_at) AS TIMESTAMP)`.
- **Embedded collections keep Intercom's list-wrapper envelope.** Fields such as `tags`, `contacts`, `teammates`, `notes`, `companies`, `linked_objects`, `ticket_parts`, and `ticket_states` are structs of the shape `{type, <inner_array>, total_count, has_more, url}`. The inner array's name varies by object (`data`, `tags`, `contacts`, `teammates`, `ticket_parts`, …) — check the schema of the specific column before you explode it.
- **Workspace-defined attribute bags are `MAP<STRING, STRING>`.** `custom_attributes` (contacts, companies, conversations), `ticket_attributes`, `metadata` and `event_details` (conversation parts, activity logs), and `input_options` all have workspace-specific keys and are therefore maps rather than structs. Use the `data_attributes` table to discover which keys exist and what their declared types are.
- **`conversation_parts.conversation_id` is injected by the connector.** Intercom's part objects carry no back-reference to their parent, so the connector stamps the parent id onto each part. It is half of the composite primary key.
- **`data_attributes.model` is injected by the connector** from the request parameter (`contact` or `company`), and the primary key is the composite `(model, full_name)`. `id` is deliberately *not* part of the key: Intercom only populates it for customer-defined attributes, so in a workspace with only built-in attributes (`custom = false`) every row would collapse to one null-id key per model and a merge would discard nearly all of them. `full_name` is always present and unique within a model.
- **`tickets.ticket_id` is the human-facing number shown in the Intercom Inbox** and is *not* usable for API lookups — join on `tickets.id`.
- **Some fields are only populated when Intercom is explicitly asked for them** and will be null here: `contacts.merge_history`, `admins.avatar`, `segments.count`, and `conversations.monitor_evaluations` / `conversations.scorecards`.
- **Open-ended enums.** `activity_type` and `part_type` are effectively open string sets that grow as Intercom ships new activity and part kinds — do not hard-code an exhaustive value list downstream.

Useful cross-table joins: `conversations.company.id` → `companies.id`; `conversations.contacts.contacts[].id` / `tickets.contacts.contacts[].id` → `contacts.id`; `conversation_parts.conversation_id` → `conversations.id`; `articles.parent_ids[]` → `help_center_collections.id`; `help_center_collections.parent_id` → `help_center_collections.id` (self-referential); `tickets.ticket_type.id` → `ticket_types.id`; `admins.team_ids[]` ↔ `teams.admin_ids[]`.

## Table Configurations

### Source & Destination

These are set directly under each `table` object in the pipeline spec:

| Option | Required | Description |
|---|---|---|
| `source_table` | Yes | Table name in the source system (one of the 14 names above) |
| `destination_catalog` | No | Target catalog (defaults to pipeline's default) |
| `destination_schema` | No | Target schema (defaults to pipeline's default) |
| `destination_table` | No | Target table name (defaults to `source_table`) |

### Common `table_configuration` options

These are set inside the `table_configuration` map alongside any source-specific options:

| Option | Required | Description |
|---|---|---|
| `scd_type` | No | `SCD_TYPE_1` (default) or `SCD_TYPE_2`. Only applicable to tables with CDC or SNAPSHOT ingestion mode; the APPEND_ONLY tables (`conversation_parts`, `activity_logs`) do not support this option. |
| `primary_keys` | No | List of columns to override the connector's default primary keys |
| `sequence_by` | No | Column used to order records for SCD Type 2 change tracking |
| `cluster_by` | No | List of columns to cluster the destination Delta table by (Liquid Clustering). Consumed by the pipeline; not forwarded to the source. |

### Special `table_configuration` options

No table *requires* a source-specific option — every table works with an empty `table_configuration`. The following options tune throughput, backfill scope, and API cost. All of them must appear in the connection's `externalOptionsAllowList` to take effect.

| Option | Applies to | Default | Description |
|--------|-----------|---------|-------------|
| `window_days` | Partitioned tables (`contacts`, `conversations`, `conversation_parts`, `tickets`, `activity_logs`) | `7` | Width of one time-window partition, in days. Minimum `1`. Lower it on high-volume workspaces to shrink each partition; raise it on quiet workspaces to cut per-request overhead. |
| `window_seconds` | Same as above | — | Window width in seconds. **Overrides `window_days`** when set. Use for sub-day windows on very busy tables. |
| `max_partitions_per_batch` | Same as above | `16` | Maximum number of partitions in a single micro-batch, which also bounds how much cursor time one micro-batch advances (`window × max_partitions_per_batch`). Minimum `1`. Raise it to increase parallelism if your cluster has spare executors. |
| `max_pages` | All tables | `500` | Hard cap on pages fetched per read, a safety valve against runaway pagination. If a warning about `max_pages` appears in the logs, records were dropped — raise this value or reduce `window_days` so each window returns fewer pages. |
| `start_timestamp` | All incremental tables | — | Lower bound (Unix epoch seconds, or an ISO-8601 timestamp) used **only when no watermark exists yet**, i.e. on the first run. Use it to avoid backfilling years of history. Ignored once a checkpoint is saved. |
| `lookback_seconds` | All incremental tables | `60` | Read-time overlap subtracted from the start of each window so records updated concurrently with the previous run are not missed. Applied at read time only — the saved offset never moves backwards. Raise it if you suspect edge-of-window misses. |
| `max_records_per_batch` | Incremental tables | `50000` | **Advisory only.** Window-drained and client-side-filtered reads must complete a full window before the cursor may advance, so truncating them would silently skip records. Exceeding this value logs a warning telling you to reduce `window_days`; it never truncates a batch. |
| `use_scroll` | `companies` | `false` | Switches company reads from `POST /companies/list` to `GET /companies/scroll`. Required for workspaces with **more than 10,000 companies**, which is the hard ceiling of the paged List API. Not the default because Intercom permits only one open scroll per app, the scroll expires after 60 idle seconds, and a mid-scroll failure cannot be resumed — it restarts from the beginning. |
| `models` | `data_attributes` | `contact,company` | Comma-separated attribute models to enumerate. `contact` and `company` are the only valid values; `conversation` was removed from this endpoint and now returns HTTP 422. |

## Data Type Mapping

| Intercom API type | Databricks type | Notes |
|-------------------|-----------------|-------|
| `string` | `STRING` | Ids, names, enums, URLs, HTML and Markdown bodies. All object `id` values are opaque strings, except `data_attributes.id`, which is numeric. |
| `integer` (Unix timestamp, seconds) | `BIGINT` | All `*_at` fields. Passed through as raw epoch seconds — **not** converted to `TIMESTAMP`. |
| `integer` (count / numeric id) | `BIGINT` | `size`, `session_count`, `user_count`, `admin_assignee_id`, `team_assignee_id`, `author_id`, `parent_ids[]`, `team_ids[]`. `BIGINT` is used everywhere to avoid 32-bit overflow. |
| `number` (floating point) | `DOUBLE` | Article reaction percentages, conversation scorecard scores. |
| `boolean` | `BOOLEAN` | `open`, `read`, `archived`, `has_hard_bounced`, `api_writable`, `redacted`, and similar flags. |
| `object` (fixed keys) | `STRUCT` | Nested single objects: `plan`, `location`, `avatar`, `source`, `ticket_state`, `ticket_type`, `statistics`, `performed_by`, `channel`, `role`. |
| `object` (list wrapper) | `STRUCT` containing `ARRAY<STRUCT>` | Intercom's `{type, <items>, total_count, has_more, url}` envelope for embedded collections. Kept intact rather than flattened; the inner array's name varies per field. |
| `object` (workspace-defined keys) | `MAP<STRING, STRING>` | `custom_attributes`, `ticket_attributes`, `metadata`, `event_details`, `input_options`. |
| `object` (locale-keyed) | `MAP<STRING, STRUCT>` | `translated_content` on `articles` and `help_center_collections`; keys are locale codes. |
| `array<T>` | `ARRAY<T>` | `attachments`, `external_references`, `options`, `team_ids`, `admin_ids`, `parent_ids`. |
| enum string | `STRING` | `role`, `state`, `priority`, `category`, `data_type`. Stored as plain strings; treat `activity_type` and `part_type` as open-ended. |
| missing / null field | same type, nullable | Absent nested objects surface as `NULL`, not `{}`. |

## How to Run

### Step 1: Clone/Copy the Source Connector Code

Follow the Lakeflow Community Connector UI, which will guide you through setting up a pipeline using the Intercom connector code.

### Step 2: Configure Your Pipeline

Update the `pipeline_spec` in the main pipeline file (e.g. `ingest.py`) to reference your Unity Catalog connection and list the tables to ingest.

A minimal spec using all defaults:

```json
{
  "pipeline_spec": {
    "connection_name": "intercom_connection",
    "object": [
      { "table": { "source_table": "contacts" } },
      { "table": { "source_table": "companies" } },
      { "table": { "source_table": "conversations" } },
      { "table": { "source_table": "tickets" } },
      { "table": { "source_table": "admins" } },
      { "table": { "source_table": "teams" } }
    ]
  }
}
```

A tuned spec for a high-volume workspace — narrower windows on the busy tables, a bounded backfill, scroll-based company reads, and contact attributes only:

```json
{
  "pipeline_spec": {
    "connection_name": "intercom_connection",
    "object": [
      {
        "table": {
          "source_table": "conversations",
          "table_configuration": {
            "window_days": "1",
            "max_partitions_per_batch": "24",
            "start_timestamp": "1735689600"
          }
        }
      },
      {
        "table": {
          "source_table": "conversation_parts",
          "table_configuration": {
            "window_seconds": "21600",
            "max_partitions_per_batch": "8",
            "start_timestamp": "1735689600"
          }
        }
      },
      {
        "table": {
          "source_table": "companies",
          "table_configuration": {
            "use_scroll": "true"
          }
        }
      },
      {
        "table": {
          "source_table": "data_attributes",
          "table_configuration": {
            "models": "contact"
          }
        }
      }
    ]
  }
}
```

Remember that `externalOptionsAllowList` on the connection must include every option you use here, or it will be dropped before reaching the connector.

(Optional) Customize the source connector code if needed for special use cases.

### Step 3: Run and Schedule the Pipeline

The first run backfills each table from `start_timestamp` (or from the beginning of history if unset) up to the moment the run started. Subsequent runs read only what changed since the saved watermark; snapshot tables are re-read in full every time.

#### Best Practices

- **Start Small**: Begin with a couple of tables (`contacts`, `conversations`) and a recent `start_timestamp`, confirm the data looks right, then widen the scope.
- **Bound the First Backfill**: Set `start_timestamp` on the incremental tables. Without it, the first run walks the entire history of the workspace, which on a large Intercom account can be a very long and API-expensive job.
- **Budget for `conversation_parts`**: it costs one extra detail request per conversation updated in the window, on top of the conversation search itself. On busy workspaces set `window_seconds` to a few hours rather than using the 7-day default.
- **Watch API Rate Limits**: Intercom enforces limits in rolling **10-second** windows. The common tiers are **1,000 requests/minute** (default for most apps), **10,000 requests/minute** (typical for established private apps), and a **25,000 requests/minute** hard cap per workspace across all apps and tokens combined. The connector reads `X-RateLimit-Remaining` / `X-RateLimit-Reset` on every response and pauses when the bucket is exhausted, and retries `429` and `5xx` responses up to 5 times with exponential backoff (1→60 s, honoring `Retry-After`). Even so, running several Intercom pipelines against the same workspace concurrently can exhaust the shared budget — stagger their schedules.
- **Serialize Scroll usage**: with `use_scroll` enabled, Intercom allows only one open scroll per app. Never run two pipelines that read `companies` with scroll against the same app at the same time.
- **Set Appropriate Schedules**: balance data freshness against API usage. Hourly is comfortable for most workspaces; sub-hourly on `conversations` / `conversation_parts` can be expensive.
- **Pin the API version**: leave `api_version` at its default. Without the `Intercom-Version` header Intercom falls back to whatever version is configured on the token, which can change server-side and silently alter the response shape.

#### Troubleshooting

**`401 Unauthorized` on every request**
The `access_token` is missing, malformed, or revoked. Regenerate it in the Developer Hub (**Configure → Authentication**) and re-enter it on the connection.

**`404` or "expired token" errors despite a token you know is valid**
Almost always the wrong region. Check whether your workspace URL is `app.eu.intercom.com` or `app.au.intercom.com` and set `region` accordingly. This is the single most common setup failure for this connector.

**`403 Forbidden` on some tables but not others**
The token lacks the scope for that object. `activity_logs` in particular usually requires an extended scope that must be approved by Intercom. Grant the missing permission in the Developer Hub and regenerate the token if required.

**A `max_pages` warning in the driver logs**
A read hit the pagination safety cap and stopped early, meaning records in that window were not emitted. Reduce `window_days` (or `window_seconds`) so each window returns fewer pages, or raise `max_pages`.

**A `max_records_per_batch` warning in the driver logs**
Informational: a batch exceeded the advisory record budget. No data was lost. Reduce `window_days` if you want smaller micro-batches.

**`companies` appears to be missing rows on a large workspace**
The paged Companies List API cannot reach past 10,000 companies. Set `use_scroll` to `true` for the `companies` table.

**`data_attributes` returns HTTP 422**
The `models` option contains an unsupported value. Only `contact` and `company` are valid; `conversation` was removed from this endpoint.

**Recently created contacts or tickets are missing from a run**
Both are read through Intercom's Search API, which is index-backed and can lag object creation by a short interval. The next run's lookback window picks them up. Increasing `lookback_seconds` widens the safety margin.

**Older conversation messages never appear**
Intercom returns at most the **500 most recent parts** per conversation. Parts beyond that are not reachable through the API and cannot be ingested.

**Deleted contacts, companies, or tickets remain in the destination**
Only `conversations` has a delete feed. For the other CDC tables a deleted or permanently archived record simply stops appearing, and the connector emits no tombstone. Run a periodic full refresh to reconcile.

## Limitations

- **Read-only** — the connector never writes back to Intercom.
- **No `GET /tickets` endpoint exists.** Intercom's Tickets API has no plain list endpoint (only `POST /tickets` to create one), so `tickets` is enumerated through `POST /tickets/search` even for a full read, using a broad always-true filter. This is a source-API constraint, not a connector choice.
- **`conversation_parts` has no endpoint of its own.** Parts are only reachable as a nested array inside each conversation's detail payload, so the connector searches for conversations updated in the window and re-fetches each one. Cost is `O(conversations updated in the window)` extra requests. Intercom additionally caps the response at the 500 most recent parts per conversation, so older parts on very long conversations are permanently unreachable.
- **Contacts search buckets timestamps by UTC calendar day.** `POST /contacts/search` normalizes every timestamp filter down to the start of its UTC day, so `updated_at > t` really behaves as `day(updated_at) > day(t)`. The connector compensates by snapping contact windows to day boundaries and padding one day outwards, which means each contacts window re-delivers up to two extra days of records at its edges. Harmless — `contacts` is a CDC table and the duplicates are deduplicated on upsert — but it does inflate the row count read per run.
- **`companies` cannot filter server-side.** There is no modified-since parameter on the Companies endpoints and the list is not ordered by `updated_at`, so every run scans the full company collection and filters client-side.
- **`articles` and `help_center_collections` also filter client-side**, relying on the endpoints' descending `updated_at` sort to terminate early. If Intercom ever changes that sort order, these tables would need a full scan.
- **Delete detection is limited to `conversations`.** Archived contacts and deleted companies/tickets silently disappear from the API with no tombstone; reconcile with a periodic full refresh.
- **Snapshot tables carry no cursor.** `admins`, `teams`, `tags`, `segments`, `data_attributes`, and `ticket_types` are re-read in full on every run. `tags` in particular has no `created_at` / `updated_at` field at all.
- **Some objects are out of scope for this version**, including `company_segments`, `notes`, `calls`, `events`, `subscription_types`, `macros`, `news_items`, `custom_object_instances`, `content_snippets`, `brands`, and `audiences`. Most are nested per-parent resources or narrow configuration surfaces.

## References

- [Intercom REST API Reference](https://developers.intercom.com/docs/references/rest-api/api.intercom.io)
- [Intercom Authentication](https://developers.intercom.com/docs/build-an-integration/learn-more/authentication)
- [Intercom Rate Limiting](https://developers.intercom.com/docs/references/rest-api/errors/rate-limiting)
- [Intercom Pagination, Sorting and Search](https://developers.intercom.com/docs/build-an-integration/learn-more/rest-apis/pagination-sorting-search)
- [Intercom Regional Data Hosting](https://www.intercom.com/help/en/articles/6124430-regional-data-hosting)
- [Intercom OpenAPI Description](https://github.com/intercom/Intercom-OpenAPI)
- [Lakeflow Community Connectors Documentation](https://docs.databricks.com/en/lakehouse-connect/)

## Connector Information

- **Source**: Intercom REST API, version `2.16` (`https://api.intercom.io`, `https://api.eu.intercom.io`, `https://api.au.intercom.io`)
- **Supported Objects**: 14 tables
- **Authentication**: Bearer access token (Developer Hub app token or personal access token)
- **Supported Ingestion Types**: `cdc`, `cdc_with_deletes`, `append`, `snapshot`
- **Delete handling**: `conversations` only, via `GET /conversations/deleted`
- **Parallel reads**: `contacts`, `conversations`, `conversation_parts`, `tickets`, `activity_logs`
