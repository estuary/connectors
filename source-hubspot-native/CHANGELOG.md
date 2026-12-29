# Changelog

## 2026-12-23

### Changed
- When the `capture_deletions` feature flag is on, deletions are captured after each page of HubSpot's deleted records is read, and the daily read continues where it left off if the capture restarts.

### Fixed
- The `contact_list_memberships` binding no longer stalls when HubSpot repeatedly fails to return one of the contact lists.

## 2026-12-22

### Added
- New `capture_deletions` feature flag captures deleted CRM records, including custom object records, as deletions.

## 2026-12-11

### Fixed
- Backfills no longer fail on objects with many properties when Capture Property History is enabled.

## 2026-11-30

### Added
- Stages in `deal_pipelines` documents now include `writePermissions`.

### Changed
- The `deal_pipelines` binding now reads HubSpot's 2026-09 Pipelines API, so pipelines and
  stages are identified by `id` instead of `pipelineId` and `stageId`.
- `deal_pipelines` documents now report whether pipelines and stages are `archived`
  instead of whether they are `active`.
- Stage `createdAt` and `updatedAt` values in `deal_pipelines` are now date-time strings
  instead of epoch milliseconds.
- Stages in `deal_pipelines` documents are now listed in `displayOrder` order.
- Destination tables for `deal_pipelines` gain `id` and `archived` columns and stop
  populating `pipelineId` and `active`.

### Removed
- `deal_pipelines` documents no longer include `objectType`, `objectTypeId`, or `default`.

## 2026-10-28

### Changed
- The `contact_list_memberships` binding uses less memory when catching up on list membership changes.

## 2026-10-26

### Changed
- The `contact_list_memberships` binding uses less memory on accounts with many contact lists.

### Fixed
- Long-running captures of `contact_list_memberships` no longer run out of memory.
- The `contact_list_memberships` binding no longer skips a membership when another contact joins the same list in the same millisecond.
- The `contact_list_memberships` binding no longer fails on accounts with ad hoc contact lists.

## 2026-09-30

### Changed
- The `forms`, `tickets`, and `e-commerce` OAuth scopes are now requested as optional
  rather than required.
- The `tickets`, `products`, and `line_items` bindings are now omitted during discovery
  when the connector wasn't granted the scope they need.

### Fixed
- Associations pointing at objects the connector cannot read are now omitted from
  captured documents instead of failing the binding outright.

## 2026-09-16

### Added
- The `properties` binding now captures property metadata for the `products`,
  `line_items`, `goals`, `leads`, `feedback_submissions`, and `orders` objects.

### Fixed
- The `properties` binding no longer fails when the connector cannot access a single
  object type.

## 2026-09-02
### Fixed
- CRM object bindings no longer fail when the HubSpot Search API returns records out
  of order. Search windows holding more than 10,000 records are split by time into
  chunks HubSpot can return completely, so result order is never relied on. Records
  HubSpot returns for a window are now always captured, even when their reported
  last-modified time falls outside it.
- The `form_submissions` binding could permanently skip submissions that arrived on a
  form while a sweep was still checking other forms. Each sweep now only emits
  submissions made at least five minutes before it started and checkpoints the newest
  one emitted, so anything newer is read by a later sweep.

### Changed
- The `form_submissions` binding now reads historical submissions through a dedicated
  backfill task that checkpoints after each form, so a restart resumes from the last
  completed form instead of re-reading every form's history in a single sweep.

## 2026-08-27
### Added
- New `leads` binding for the HubSpot Leads object. Leads requires a Sales Hub
  Professional or Enterprise subscription, and the binding is only discovered for accounts
  that grant the `crm.objects.leads.read` scope. Because HubSpot grants optional scopes at
  install time, existing OAuth captures must re-authorize before `leads` is discovered.

## 2026-08-04
### Fixed
- Sourced schemas now describe the `_meta` field.

## 2026-07-29
### Fixed
- The `forms` binding now captures `captured`, `flow`, and `blog_comment` forms in
  addition to the already captured `hubspot` forms.
- The `form_submissions` binding now captures submissions for `captured` and `flow`
  form in addition to submissions already captured for `hubspot` forms. Submissions
  for `blog_comment` forms are not captured because HubSpot responds with a 400 error
  when requesting submissions for those forms.