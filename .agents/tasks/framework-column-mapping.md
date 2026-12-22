---
slug: framework-column-mapping
branch: framework-column-mapping
owner: claude
status: in-progress
started: 2026-12-21
---

## Goal

Keep the columns of the framework's own records in the format of `JdbcColumnMapping`,
whatever column mapping the application sets.

## Context

- The framework reads its records by their columns. For example, it reads the event store
  page by page by the time of creation, stored as `int64` nanoseconds. A custom mapping
  that changed this format would break such reads.
- Before this change, `setColumnMapping()` applied to every table, and `setCustomMapping()`
  accepted the types of the framework records, such as `InboxMessage`. A custom mapping set
  for an entity state type also reached the state history of that entity.
- Decided by the owner (2026-12-21), alongside the same change in `gcloud-jvm`:
  - The columns of the framework records always use the mapping of this library. An application
    cannot override them. Its own mapping applies only to its own records. The docs say so.
  - No Spine 2.0 data exists, so no migration is needed.
  - `Tenant` is not one of them: the framework does not query the tenants by their columns,
    so their format needs no lock.
- The framework records: `Event` (the event log and the entities' event journals),
  `InboxMessage`, `CatchUp`, `ShardSessionRecord`, and the entities' state history
  (`EntityStateKey` identifiers). The state history has the entity state class as its source
  type, like the entity storage itself, so it is told apart by its identifier type.

## Plan

- [x] `config/FrameworkRecords`: which specs are framework ones, and their column mapping.
- [x] `TableSpecs` resolves the framework records to it; `setCustomMapping()` rejects
      the framework record types.
- [x] Tests: `FrameworkRecordsSpec`; rework the tests that customized `InboxMessage` and
      the state history.
- [x] Docs: Javadoc of `JdbcStorageFactory`, `docs/tables.md`.
- [x] Bump the version; `./gradlew build dokkaGenerate`; pre-PR; draft PR.
- [x] Upgrade to core-jvm `2.0.0-SNAPSHOT.1082` (from `.801`), with the Base, Validation,
      compiler, Logging, TestLib, Time and ToolBase versions that core was built with.
- [x] Use core-jvm's `io.spine.server.storage.FrameworkRecords` (core-jvm#1830) instead of
      the local copy; keep only the choice of `JdbcColumnMapping` here. CI passes only after
      core-jvm#1830 is published.
- [x] Bump core-jvm to `2.0.0-SNAPSHOT.1083`, the first version with `FrameworkRecords` whose
      artifacts are attested: `.1082` was published only in part, and never attested.
- [x] Bump the `local/` dependencies to their latest snapshots: only Base was behind
      (`.477` → `.478`). The `2.0.0-M1` builds are left to the M1 retarget.
