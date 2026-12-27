# task-history-cleanup Specification

## Purpose

Provides configurable, daily scheduled cleanup of historical terminal task records in MySQL using daily partition drops with safe fallback deletion, persisted system settings, and admin APIs.

## Requirements

### Requirement: Persistent system settings and default cleanup policy

The system SHALL persist the task history cleanup policy and last-run summary in a `system_settings` table. When no policy row exists yet, the system SHALL default to `enabled=false`, `retention_days=7`, `schedule_time="03:00"`, and `statuses=["SUCCEEDED", "EXPIRED"]`.

#### Scenario: First-time read returns safe defaults
- **WHEN** an administrator calls `GET /api/v1/admin/settings/task-cleanup` before any policy has been saved
- **THEN** the response returns `enabled=false`, `retention_days=7`, `schedule_time="03:00"`, `statuses=["SUCCEEDED", "EXPIRED"]`, and `last_run=null`.

### Requirement: Protected status enforcement and policy validation

The system SHALL reject any cleanup policy update that includes protected active statuses (`DELAYED`, `READY`, `RUNNING`), an empty `statuses` list, unknown status names, `retention_days < 1`, or an invalid `schedule_time` outside `HH:MM` 24-hour format. Only subsets of `{"SUCCEEDED", "EXPIRED", "DEAD"}` SHALL be accepted.

#### Scenario: Rejecting protected active status in update request
- **WHEN** an administrator sends `PATCH /api/v1/admin/settings/task-cleanup` with `statuses=["SUCCEEDED", "DELAYED"]`
- **THEN** the server rejects the request with HTTP 422 and leaves the existing policy unchanged.

#### Scenario: Rejecting non-admin access
- **WHEN** a non-administrator calls any `/api/v1/admin/settings/task-cleanup*` endpoint
- **THEN** the server returns HTTP 403 Forbidden.

### Requirement: MySQL daily partition drop with residual protection

On MySQL, when cleaning historical `task_records` partitions older than `retention_days` UTC days (while retaining at least one partition), the system SHALL execute `ALTER TABLE task_records DROP PARTITION` for each eligible `pYYYYMMDD` partition that contains zero rows with a status outside the configured `statuses`. If protected rows exist inside an eligible partition, the system SHALL skip dropping that partition and delete only rows matching `statuses` in batches within that partition's UTC day range.

#### Scenario: Dropping a clean expired partition
- **WHEN** a partition `pYYYYMMDD` is strictly older than `today_utc - retention_days` and contains only rows whose status is in the configured `statuses`
- **THEN** the system drops that partition under the partition maintenance advisory lock and increments `dropped_partitions`.

#### Scenario: Protecting a partition with residual active or DEAD rows
- **WHEN** an expired partition contains at least one row whose status is not in the configured `statuses`
- **THEN** the system does NOT drop the partition, records it in `skipped_partitions`, deletes matching terminal rows in batches within that day range, and reports the deleted row count.

### Requirement: Non-partitioned database fallback deletion

On non-MySQL databases (such as SQLite), the system SHALL delete rows in batches where `created_at < cutoff` and `status` is in the configured `statuses`, leaving all rows with other statuses intact.

#### Scenario: SQLite cleanup preserves protected statuses
- **WHEN** cleanup runs on SQLite with `retention_days=7` and `statuses=["SUCCEEDED", "EXPIRED"]`
- **THEN** only `SUCCEEDED` and `EXPIRED` rows older than 7 days are deleted, while `DELAYED`, `READY`, `RUNNING`, and `DEAD` rows remain untouched.

### Requirement: Daily fixed-time scheduling with single-run guarantee

When `enabled=true`, the background scheduler SHALL evaluate the server's local clock against `schedule_time` (`HH:MM`) and trigger cleanup at most once per local calendar date using a distributed Redis lock and a persisted `last_scheduled_date` marker.

#### Scenario: Scheduled cleanup runs once after schedule_time
- **WHEN** `enabled=true`, current server local time is at or after `schedule_time`, and `last_scheduled_date` is earlier than today's local date
- **THEN** the scheduler acquires the cleanup lock, runs cleanup, updates `last_scheduled_date` to today and saves `last_run` summary, and skips subsequent checks for the rest of that day.

### Requirement: Manual cleanup trigger API

Administrators SHALL be able to trigger an immediate cleanup run via `POST /api/v1/admin/settings/task-cleanup/run` regardless of whether `enabled` is true or false, receiving the run summary (dropped partitions, deleted rows, skipped partitions, duration, error if any) and persisting it as `last_run`.

#### Scenario: Manual trigger while auto-cleanup is disabled
- **WHEN** `enabled=false` and an administrator calls `POST /api/v1/admin/settings/task-cleanup/run`
- **THEN** the system executes cleanup using the persisted `retention_days` and `statuses`, persists `last_run`, and returns HTTP 200 with the run result.
