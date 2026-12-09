# CLAUDE.md

Guidance for working in this repository.

## What this package is

A Django domain-event log with in-process fan-out. `fire()` records a typed
event to a database table **inside the caller's transaction**; a relay delivers
it to registered receivers afterwards, at-least-once, with per-receiver retry
and dead-lettering.

The one sentence everything else follows from: **the event exists if and only if
the change committed.** That is what closes the dual-write gap, and it is why
`fire()` means "record intent" rather than "call receivers".

It is deliberately **not** a signals replacement, and must not be positioned as
one: a database write per event rules out chatty notification use. What it is
instead is a log with three properties signals structurally cannot have - a
crash story, durable attribution, and queryable introspection.

No dependency on the AG-UI / drf-services family, in either direction, now or
planned.

## Commands

| Command | Does |
| --- | --- |
| `make init` | Sync all dependency groups and install the pre-commit hooks |
| `make test` | pytest with the 100% line+branch coverage gate |
| `make lint` | `ruff check` plus `ty check` |
| `make format-check` | `ruff format --check --diff` (CI runs this; `make lint` does not) |
| `make docs-build` | `mkdocs build --strict` |
| `make release-bump VERSION=X.Y.Z` | Rewrite the version and promote the changelog section |
| `RELEASE_BRANCH=release/X.Y.Z make release-check-branch` | Refuse a release branch whose version file, CHANGELOG heading or tag does not name X.Y.Z |

Run the suite against Postgres locally with `DDE_TEST_DATABASE=postgres` and the
usual `PG*` environment variables pointing at a server. Add `DDE_TEST_USE_TZ=false`
to run it under `USE_TZ = False`, as CI does on Postgres: the package takes "now"
from `django.utils.timezone.now()` and puts every datetime an application hands
in through `utils.in_project_time`, so its values follow the project's setting,
and an aware value meeting a naive one raises only under the other setting. On
SQLite that run fails in the suite's own fixtures, which write aware values
SQLite refuses under the setting; read its failures for a package frame.
`DDE_TEST_TIME_ZONE` replaces the suite's `TIME_ZONE` (America/Chicago); a run
under a zone with a different offset, such as `Asia/Kolkata`, finds a test that
wrote Chicago's wall time into a constant.

`DDE_TEST_DATABASE=mysql` runs it against MySQL, with `MYSQL_HOST`, `MYSQL_PORT`,
`MYSQL_USER`, `MYSQL_PASSWORD` and `MYSQL_DATABASE` (defaults: root with no
password on `127.0.0.1:3306`). The driver is in no dependency group, because
mysqlclient builds against MySQL's client headers: `uv pip install mysqlclient`
into the venv, again after every `uv sync` or `uv run` that re-syncs it away, or
drive `.venv/bin/python -m pytest` directly. Under `DDE_TEST_USE_TZ=false` MySQL
refuses the suite's aware fixtures exactly as SQLite does, so that run is for
Postgres.

## Structural rules

Non-negotiable. They keep the package navigable.

1. **One exported class or function per file.** The file is named after the
   exported symbol in `snake_case`.
2. **Private helpers used only in one file** stay in that file with a `_name`
   prefix.
3. **Non-exported helpers shared across files** go in that package's `utils.py`.
4. **Top-level imports only.** Lazy or function-local imports are forbidden
   unless a circular import is proven, or the import targets a declared optional
   dependency gated behind an opt-in. Document the reason inline.
5. **Full type annotations on every function and method signature.** `Any` is
   allowed only at the Django boundary where the type genuinely is `Any`.
6. **`__init__.py` is the only re-export point.** Each `__init__.py` lists the
   public surface in `__all__`. Internal modules import from leaf paths, never
   from the package's `__init__`.
7. **The package root is a table of contents, not a drawer.** It holds
   `__init__.py`, `version.py`, `settings.py`, `apps.py`, `checks.py`, `utils.py`
   and nothing else; everything the package does lives in a subpackage named for
   a **concern** - `declaration/`, `delivery/`, `scope/`, `introspection/`,
   `operations/`, `testing/` - never for a kind of thing, since `helpers/`,
   `core/` and `common/` name nothing and become a flat root one level down.
   Three modules on one concern earn a directory. Name it with a **noun**, as
   `delivery` rather than "delivering" and `introspection` rather than
   "introspecting"; `declaring/` was renamed to `declaration/` on 2026-09-10 for
   that reason, having been taken from the docs page title, where a gerund is the
   natural English and the wrong Python. `testing/` keeps its gerund because that
   one is a convention with `django.test` and `pytest` behind it.
   `types/` is the one standing
   subpackage, for value-shape carriers. There is no `exceptions/`: an exception
   lives beside its raiser, which is why `payload_upgrade_failed.py` is at the
   root next to the `utils.py` that raises it.

   This replaced a rule reading "behavioural code lives at the package root",
   which did not merely permit the flat root but required it - and had produced
   33 modules there, with `catalogue` and `outbox_health` existing twice each.
   Every other rule above governs a file; this is the one that governs a
   directory.

8. **Two kinds of string in a migration match the same grep and need opposite
   treatment.** A `validators=`, `default=`, `upload_to=` or `through=` entry is
   a **module path** and has to follow the module when it moves. A `to=` entry is
   **`app_label.ModelName`** and must survive a regroup untouched. They look
   identical here only because this app's label equals its package name, so a
   blanket rewrite of `django_domain_events.` corrupts every `to=` it touches.
   Done once, on 2026-09-10, turning `to="django_domain_events.eventrecord"` into
   a three-part path. The suite caught it immediately because it builds its test
   database through migrations, but the general form is quieter:
   `migrations.utils.resolve_relation` splits with `maxsplit=1`, so an extra dot
   does not raise there - it yields a model name no registered model matches, and
   fails later pointing at the relation rather than at the edit.

9. **A concern subpackage re-exports nothing.** Its `__init__.py` is empty.
   These are internal groupings and the package root is the public surface, so a
   re-export buys nothing and costs a class of circular import: a leaf import
   runs the parent first, so an eager `declaration/__init__` makes
   `declaration.registry` pull in `event`, which imports `utils`, which imports
   `registry`. `models/`, `types/` and `codecs/` do re-export, because nothing
   inside them imports back out.

## Constraints that look like tidy-ups

Each of these reads as an oversight and is not. They are here rather than as
comments in the files because the code cannot carry the reason at the point
someone would change it.

- **The re-exports in `__init__.py` are eager, and must stay eager.** A lazy PEP
  562 `__getattr__` is the obvious alternative and it does not hold: under
  one-symbol-per-file the module and the symbol share a name, so importing
  `django_domain_events.fire` binds the *module* as an attribute of the package
  and `from django_domain_events import fire` then returns a module. Caching the
  resolved value only wins if nothing imports the submodule afterwards, and the
  internals do.
- **The model-touching modules at the package root import models inside their
  functions.**
  Django imports an app's package before the app registry is ready, and
  `__init__` re-exports those functions, so a module-level model import raises
  `AppRegistryNotReady` at startup. Nothing outside `models/` names a model in a
  signature, so the annotations need no import either.
- **`admin/` is the one package that may import models at module level.**
  Django's `autodiscover_modules("admin")` runs from `AdminConfig.ready()`,
  after the app registry is populated, and nothing re-exports these modules from
  the package `__init__`. The rule above applies to the modules `__init__`
  re-exports, not to every module that names a model.
- **The test settings install `django.contrib.admin` for real**, with the
  middleware, templates and URLconf it wants. A hand-built `ModelAdmin` in a
  test would pass with `django_domain_events/admin/` never imported at all, and
  whether Django's autodiscovery finds it is the integration worth testing.
- **`codecs/__init__.py` does not export `DaciteCodec`.** It imports an optional
  extra; re-exporting it would pull `dacite` in for anyone touching the package
  at all. It is referenced by full dotted path in settings.

## Adding a feature

Branch first, always. Three touchpoints per change: the source file, the
`__init__.py` re-export, and the mirrored test file.

## Tests

`tests/` mirrors the source tree, one file per source file with the same name.
`pytest-asyncio` runs in auto mode. The coverage gate is **100% line and
branch**.

Never `# pragma: no cover`. If a branch cannot be reached, that is a signal to
restructure the code, not to exempt it.

Two rules specific to this package:

- **Every guarantee needs a test that fails when the guarantee is removed.**
  Delete `robust=True` from the `on_commit` registration and a test must go red.
  Replace a leased claim with mark-and-hope and a test must go red. Read a
  `ContextVar` inside deferred code and a test must go red. A test that passes
  either way is documentation, not a gate.
- **Concurrency is tested with real connections.** A `SKIP LOCKED` test that
  runs on a single connection proves nothing. Those tests need two threads and
  `transaction=True`, and they only mean something on a server: Postgres and
  MySQL both run them. Skip them with `connection.vendor == "sqlite"` or the
  `skip_locked_backend` fixture, never a module-level read of
  `connection.features`: on MySQL that queries the server, and at collection
  time pytest-django refuses it and takes the whole module down.
- **The SQLite matrix is the coverage gate; the Postgres and MySQL jobs are
  correctness gates.** Every line is reachable on SQLite, which is why the relay's
  concurrency guard is a separate function from its loop. Two of those lines
  only run where locks cannot be skipped, so they are unreachable on Postgres and
  MySQL by definition, and those jobs run with `--cov-fail-under=0`.
- **A test whose outcome depends on the backend must say so.** One that passes
  only because SQLite refuses something is passing for the wrong reason: the
  relay command test hung the entire Postgres suite until it was guarded,
  because without `--passes` the relay runs forever and only SQLite was
  stopping it.

## Type checking

`ty`, scoped to `django_domain_events` via `[tool.ty.environment]`. The package
ships `py.typed`, so consumers get the annotations.

**`ty` cannot see a foreign key's implicit `<fk>_id`**, because Django creates it
at runtime and ty has no Django support. Tracked upstream as astral-sh/ty#1018.
Do not reach for django-stubs, a newer ty, a configuration setting or a different
declaration style; all four were measured on 2026-09-10 and none of them helps.

**Prefer traversing the relation to reading the id.** `self.event` rather than
`self.event_id` needs no annotation, and it is usually the better string anyway:
`EventRecord.__str__` is `name#pk`, so a delivery reads
`receiver <- shop.OrderPlaced#42` where the raw id read `receiver <- event 42` -
the join key *and* what the event was. It costs one query on an instance that did
not fetch the relation, so keep `select_related` in mind for anything rendering a
list. There are no `<fk>_id` reads left in this package.

If a traversal ever is the wrong answer, declare a bare annotation beside the
field rather than suppressing the rule: the annotation supplies a real type, so
`self.event_id.upper()` is still caught, where a suppression leaves it unknown.

Never a mypy-style `# type: ignore` in the package - a pre-commit hook rejects
it, because nothing here reads that pragma and leaving one implies a checker
that is not running.

## Comment budget

`#` comments and docstrings both count, in the package and in the tests:

- A class: at most three lines (its docstring plus comments in its body outside its methods).
- A function or method: at most one line (docstring plus comments inside it, or directly
  above it).
- A module: nothing before the first import (no module docstring, no header comment); a
  package `__init__.py` with nothing to export is empty.
- Exempt: directives (`# noqa`, `# ty:`, `# vX.Y.Z` pins), migrations, and a docstring
  the code or a test reads through `__doc__`, which is data.

A docstring a `:::` page renders (the object, and its public members unless `members:`
narrows them) is exempt too: it is the API reference. Comments around it still count.
Condense rather than move: a reason that does not fit is cut, not relocated to prose
elsewhere. The exception is a walkthrough comment inside a `--8<--` snippet section of a
`docs/` example: its prose moves onto the page beside the include. A body left empty by a removed docstring takes `...`. Ruff's E501 is on at 100
columns and `ruff format` never wraps a comment, so a line that does not fit is
condensed, not wrapped; an unbreakable string such as a URL takes `# noqa: E501`. The workbench's
`bin/comment-budget.py` lists the violations.

## Linting and formatting

`ruff` is the source of truth for both. Use `...` rather than `pass` for empty
bodies.

`make lint` does **not** run `ruff format --check`, and CI does. Run
`uv run ruff format --check` before pushing.

## Imports inside the package

Absolute and fully qualified, never relative - `ban-relative-imports = "all"` is
configured and enforced. isort order is stdlib, third party, first party.

`from __future__ import annotations` goes at the top of every annotated file -
the package, the tests and the example project alike. `required-imports` in the
isort config is what enforces it rather than leaving it to memory, and the two
exemptions are re-export `__init__.py` files and Django's generated migrations.

## Compatibility floor

| | Minimum | Tested against |
| --- | --- | --- |
| Python | 3.10 | 3.10 through 3.14 |
| Django | 4.2 | 4.2, 5.0, 5.1, 5.2, 6.0, 6.1 |
| Postgres | 12 | 17 (the relay half only) |
| MySQL | 8.0 | 8.4 (the whole suite, under `USE_TZ = True`) |

`django.contrib.auth` must be installed: the event row's `actor` foreign key
targets `AUTH_USER_MODEL` and the migration declares a swappable dependency on
it, so a project without it cannot migrate at all.

The Django floor is **4.2 for a reason**: `transaction.on_commit(robust=True)`.
Without it, one best-effort receiver raising cancels every later callback
registered in the same transaction, which silently deletes the other receivers'
work. Do not lower it.

The relay requires `SELECT ... FOR UPDATE SKIP LOCKED`. Declaration, the
in-transaction and post-commit timings, and the test helper all work on SQLite;
the long-running relay refuses to start where the statement is unavailable, and
says why.

## CI and pre-commit

Twelve jobs in `tests.yml`: `lint`, `docs`, `example` (runs the shop's checks,
migrations and asserting demo), `release-branch` (a `release/` PR only, see Releasing), `floor` (resolves every declared dependency at
the bottom of its window and runs the suite there), `test` (the Python x Django
matrix on SQLite), `test-postgres` (a real server, for the half SQLite cannot
exercise, run once under each `USE_TZ`), `test-psycopg2` (the same server under
psycopg2 with psycopg 3 uninstalled, since Django prefers psycopg 3 whenever it
can import it), `test-mysql` (the whole suite on a MySQL 8.4 server, where
inserts return no ids, a DELETE cannot read its own table and DDL does not roll
back), `coverage-badge`, `secrets`, and the `tests-passed` gate that
branch protection points at.

Releases are **main-triggered**: `make release-bump`, edit the changelog, open a
PR, and merging to `main` runs the release. There is no tag to push - the
workflow creates the tag after PyPI accepts the upload, which is also why
`make release-publish-finalize` exists for the case where it does not.

Pre-commit runs gitleaks, the standard hygiene hooks, ruff, ty, and four
convention guards: no local filesystem paths, no internal plan-step labels, no
mypy-style type-ignore, and no emoji or marker glyphs in any committed file.

## Releasing

```
make release-bump VERSION=X.Y.Z   # rewrites version.py, promotes the changelog
# edit CHANGELOG.md to fill in the new section, review the diff
# open a PR, get it reviewed, merge to main
```

Cut a release from a branch named `release/X.Y.Z` (a suffix, `release/X.Y.Z-anything`, is
allowed). A PR from such a branch runs `make release-check-branch` in CI (the
`release branch version` job): it fails until `version.py` reads X.Y.Z, CHANGELOG.md has a
`## [X.Y.Z]` section and `vX.Y.Z` is not yet tagged, since a merge without the bump releases
nothing. A release PR from any other branch name, `fix/...` included, is not seen by the
check, and the bump is then on you.

The release job on `main` short-circuits to a no-op when a `vX.Y.Z` tag for the
version in source already exists on origin, so an ordinary merge costs nothing.

That guard is why the scaffold sits at `0.0.0` with a matching `v0.0.0` tag. A
new repository has no tags at all, so without one the very first push to `main`
reads the scaffold version as unreleased and runs a real release attempt - which
gets as far as building distributions before failing on the missing changelog
section. Nothing is published and no tag is created, but the repository starts
life with a red release run. The first real release is
`make release-bump VERSION=0.1.0`.

One-time setup, none of which can be done from a checkout: a PyPI Trusted
Publisher pointing at this repo with workflow `release.yml` and environment
`pypi`; a `pypi` GitHub Environment; GitHub Pages serving from `gh-pages`; and
branch protection requiring the `tests-passed` check.
