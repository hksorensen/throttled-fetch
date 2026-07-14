# CLAUDE_WORKFLOW.md — throttled-fetch
Opdateret: 2026-07-14

## Status
Session 1 — Task 1 implemented.

## Kendte todos
- [x] Task 1: Init, cleanup og refactor (se handoff/claude_code/throttled_fetch_spec_init_and_cleanup.md)

## session_files
session_files: []

## API-overflade
- `BulkDownloader` — abstract base class; subclass and implement `id_for`
- `parse_manifest(records) -> list[ManifestItem]` — validate and parse raw dicts
- `ManifestItem` — frozen dataclass: doi, url, stem, group
- `split_oversized(manifest, cooldown_sec, max_seconds, key_fn) -> list[Job]`
- `pack_jobs(jobs, num_threads) -> list[list[Job]]`
- `StemDownloader` — concrete subclass using stem as filename id

## Installeret i
- base (hvis relevant)

## Arkitekturbeslutninger
- 2026-07-14: Projekt oprettet med `dh4pmp project create package`
- 2026-07-14: `group_for` som instansmetode på BulkDownloader (ikke fri funktion)
- 2026-07-14: `pack_jobs` som direkte LPT uden `bin_by_key`
- 2026-07-14: `StemDownloader` eksporteres ikke fra `__init__.py` — brugeren nedarver `BulkDownloader`
