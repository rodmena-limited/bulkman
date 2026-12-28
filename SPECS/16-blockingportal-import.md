# Import BlockingPortal from anyio.from_thread; release 2.0.5

Ticket: issuedb #1 (local database on the maintainer's laptop; this repository does not track its ticket database)
Status: RELEASED. bulkman 2.0.5 published to PyPI 2026-12-28, tag v2.0.5.
Authorized by Farshid Ashouri (direct), 2026-12-28: pull, fix and release.
Originated: cmi5 test run of 2026-12-27, which printed the deprecation warning.

## EARS Requirements

- R1 (Unwanted behavior): If bulkman.sync_bridge is imported with anyio 4.16.0, then
  the import shall not emit the DeprecationWarning for `anyio.abc.BlockingPortal`.
- R2 (Ubiquitous): bulkman shall keep working with every anyio version that its
  requirement `anyio>=4.0.0` admits.
- R3 (Quality, quantified): The full suite shall report 0 failures and 0 errors with
  anyio 4.0.0 and with anyio 4.16.0, with coverage at or above the 90 percent gate.

## Synthesis

Localised fix. Solution domain: anyio's public API; the concept is the canonical
import path. No new component and no new dependency.

- `from anyio.from_thread import BlockingPortal` [CHOSEN: measured on anyio 4.0.0,
  4.9.0, 4.12.0 and 4.16.0, both names give the same class]
- try/except over both paths [REJECTED: the new path exists in every admitted version]
- cap anyio below the version that removes the alias [REJECTED: keeps the warning and
  limits every consumer]

Release vehicle: patch release 2.0.5, one import line, no API change.

## Verification

resilient-circuit 0.8.6, one fresh PostgreSQL 18 server per run, 2026-12-28.

- R1: tests/test_import_warnings.py failed on the 2.0.4 import with anyio 4.16.0 and
  passes with the new one.
- R2, R3: full suite, 158 tests, 155 passed, 3 pre-existing skips, 0 failures,
  0 errors, coverage 93.88 percent, in each of these four runs: Python 3.14, 3.13 and
  3.12 with anyio 4.16.0, and Python 3.12 with anyio 4.0.0. The anyio 4.0.0 pytest
  plugin has no `anyio_mode`, so that run marked the async tests through a helper
  plugin that is not in the repository.
- GitHub's existing workflow passed on Python 3.11, 3.12, 3.13 and 3.14 for main and
  for the tag. The published wheel, installed from PyPI into a clean environment,
  imports without the warning and runs a BulkheadSync call.
- Not run: Python 3.9 and 3.10, and the versions between 4.0.0 and 4.16.0 beyond
  the import check on 4.9.0 and 4.12.0.
- ruff, black --check and mypy: clean.
