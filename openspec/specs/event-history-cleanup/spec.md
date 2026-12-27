# event-history-cleanup Specification

## Purpose

Provides configurable, daily scheduled cleanup of historical event records, delivery dispatches, and Kafka outbox rows using dependency-ordered batched deletions with strict `PENDING` and referential protection, persisted in `system_settings`, and managed via admin APIs.

## Requirements

### Requirement: Persistent event cleanup policy and safe defaults

The system SHALL persist the event history cleanup policy and last-run summary in the existing `system_settings` table under keys `event_history_cleanup` and `event_history_cleanup_last_run`. When no policy row exists yet, the system SHALL default to `enabled=false`, `retention_days=30`, `schedule_time="03:30"`, and `last_scheduled_date=null`.

#### Scenario: First-time read returns safe defaults
- **WHEN** an administrator calls `GET /api/v1/admin/settings/event-cleanup` before any policy has been saved
- **THEN** the response returns `enabled=false`, `retention_days=30`, `schedule_time="03:30"`, `last_scheduled_date=null`, and `last_run=null`.

### Requirement: Policy validation and admin-only access

The system SHALL restrict all `/api/v1/admin/settings/event-cleanup*` endpoints to administrators (returning HTTP 403 for non-admins) and SHALL reject updates with `retention_days < 1`, invalid `schedule_time` outside 24-hour `HH:MM` format, or unknown extra fields with HTTP 422. Updating the policy SHALL preserve `last_scheduled_date`.

#### Scenario: Rejecting invalid policy updates
- **WHEN** an administrator sends `PATCH /api/v1/admin/settings/event-cleanup` with `retention_days=0`, `schedule_time="25:00"`, or an unknown field
- **THEN** the server rejects the request with HTTP 422 and leaves the existing policy unchanged.

#### Scenario: Rejecting non-admin access
- **WHEN** a non-administrator calls any `/api/v1/admin/settings/event-cleanup*` endpoint
- **THEN** the server returns HTTP 403 Forbidden.

### Requirement: Dependency-ordered batched deletion with PENDING and referential protection

When executing event history cleanup for `cutoff_utc = today_utc - retention_days`, the system SHALL delete expired rows in short transactional batches in dependency order:
1. `event_kafka_outbox`: delete only rows with `created_at < cutoff_utc` and `status = 'PUBLISHED'`. `PENDING` rows SHALL be preserved.
2. `delivery_dispatches`: delete only rows with `created_at < cutoff_utc` and `status != 'PENDING'`. `PENDING` rows SHALL be preserved.
3. `event_records`: delete only rows with `created_at < cutoff_utc` that have NO remaining associated rows in either `delivery_dispatches` or `event_kafka_outbox`. Any expired event still referenced by a `PENDING` or non-expired child row SHALL be preserved and counted in `skipped_event_rows`.

#### Scenario: Cleaning expired completed records while protecting pending and rerun-referenced events
- **WHEN** cleanup runs with `retention_days=30` against a database containing expired `PUBLISHED` outbox rows, expired non-`PENDING` dispatches, expired completed events, expired `PENDING` outbox/dispatch rows, and an expired event referenced by a recent rerun dispatch
- **THEN** only the expired `PUBLISHED` outbox rows, expired non-`PENDING` dispatches, and unreferenced expired events are deleted; all `PENDING` rows, recent rows, and their parent events remain intact; and `skipped_event_rows` equals the count of remaining expired events.

### Requirement: Daily fixed-time scheduling with single-run guarantee

When `enabled=true`, the background scheduler SHALL evaluate the server's local clock against `schedule_time` (`HH:MM`) and trigger event history cleanup at most once per local calendar date using the distributed Redis lock `{prefix}:lock:event_history_cleanup` and persisted `last_scheduled_date` marker.

#### Scenario: Scheduled event cleanup runs once after schedule_time
- **WHEN** `enabled=true`, current server local time is at or after `schedule_time`, and `last_scheduled_date` is earlier than today's local date
- **THEN** the scheduler acquires the Redis lock, runs cleanup, updates `last_scheduled_date` to today and saves `last_run` summary, and skips subsequent checks for the rest of that day.

### Requirement: Manual event cleanup trigger API

Administrators SHALL be able to trigger an immediate event history cleanup run via `POST /api/v1/admin/settings/event-cleanup/run` regardless of whether `enabled` is true or false, receiving the run summary (`deleted_outbox_rows`, `deleted_dispatch_rows`, `deleted_event_rows`, `skipped_event_rows`, `duration_ms`, `error`) and persisting it as `last_run`. If another cleanup run holds the lock, the endpoint SHALL return HTTP 409 Conflict.

#### Scenario: Manual trigger while auto-cleanup is disabled
- **WHEN** `enabled=false` and an administrator calls `POST /api/v1/admin/settings/event-cleanup/run`
- **THEN** the system executes cleanup using the persisted `retention_days`, persists `last_run`, and returns HTTP 200 with the run result.

#### Scenario: Manual trigger conflict when lock is held
- **WHEN** the `{prefix}:lock:event_history_cleanup` lock is already held and an administrator calls `POST /api/v1/admin/settings/event-cleanup/run`
- **THEN** the system returns HTTP 409 Conflict.
