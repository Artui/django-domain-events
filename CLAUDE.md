# django-domain-events

A Django domain-event log with in-process fan-out. `fire()` writes a typed event to a table
inside the caller's transaction, and a relay then delivers it to each registered receiver at
least once, with retry and dead-lettering per receiver.

Everything follows from one sentence: **the event exists if and only if the change
committed.** `fire()` records an intent; it does not call receivers. This is not a replacement
for Django signals, and a database write per event makes it wrong for chatty notifications.

It depends on no other package by the same author.

## Commands

- What CI checks, except the version matrix, the database servers, the lowest declared
  versions, the example project, a release branch's version and the scan of the history for
  secrets: `make lint format-check test docs-build && uv run pre-commit run --all-files`
- One test file: `uv run pytest tests/delivery/test_fire.py --no-cov`. Without `--no-cov` it
  fails the 100% coverage gate, which counts the whole package.
- The example project, from `examples/shop`: `uv run --project ../.. python manage.py migrate`,
  then the same with `demo`. The demo checks what it prints and exits non-zero when a claim
  stops being true.
- The suite on Postgres: `DDE_TEST_DATABASE=postgres`, with the usual `PG*` variables. Add
  `DDE_TEST_USE_TZ=false` for naive datetimes; that run is for Postgres only, because SQLite and
  MySQL refuse the suite's own aware fixtures under it.
- The suite on MySQL: `DDE_TEST_DATABASE=mysql`, with `MYSQL_*` variables. The driver is in no
  dependency group, so run `uv pip install mysqlclient` first, then `uv run --no-sync pytest`.
- `DDE_TEST_TIME_ZONE=Asia/Kolkata` finds a test that wrote the default zone's offset into a
  constant.

Style, layering, comment length and the like are checks, in `pyproject.toml` and
`.pre-commit-config.yaml`; their messages say what to do.

## Where code goes

- A subpackage is named for a concern, with a noun (`declaration/`, `delivery/`, `scope/`),
  never for a kind of thing (`helpers/`, `common/`). The exception is `types/`, for value types.
  An exception class lives beside the code that raises it.
- A helper that one file uses stays there with a leading underscore. One that several files
  share goes in that subpackage's `utils.py`.
- **A concern subpackage's `__init__.py` is empty.** Importing a leaf runs its parent first, so
  a re-export there makes import cycles. `admin/`, `checks/`, `codecs/`, `models/`, `settings/` and
  `types/` do re-export.
- `delivery/deliver.py`, `delivery/wake.py` and `scope/causation.py` only re-export, for
  projects that import from them. `tests/test_import_paths.py` holds every name that moved.
- A new public name is added to the root's `__init__.py` and its `__all__`.

## What the package root may import

Django imports the root while it is still loading apps, when no model can be imported yet.

- **A function the root re-exports imports its models inside the function.** At module level
  the import raises `AppRegistryNotReady` when the project starts. `admin/` and the management
  commands load later, and the root does not re-export them, so they import models at the top.
- **The re-exports are eager and stay eager.** A module and its function share a name, and a
  lazy `__getattr__` runs only for a name that is not there yet: one submodule of the same name
  bound first, and the import returns a module.
- **`codecs/__init__.py` does not export `DaciteCodec`**, which needs the optional `dacite`.
  A project names it in settings by its full path.

## Paths and names that are stored outside this repository

- **`delivery.django_tasks_backend.deliver_delivery` cannot move.** A queued message holds its
  module path, so a move strands every message already queued. That file is exempt from the
  one-export check for this reason.
- **The Celery task's name is `TASK_NAME`, not its module path**, so it could move.
  `delivery.celery_backend` still has to register it when imported: projects list that module in
  Celery's `imports`.
- **What happens to one delivery is logged to `django_domain_events.delivery.deliver`**, by way
  of `delivery_logger` in `delivery/utils.py`, not under the module's own name. Operators
  filter on it.
- **In a migration, `to="django_domain_events.eventrecord"` is an app label and a model, not a
  module path.** It looks like one here because the label equals the package name. Never rewrite
  it when moving a module. A `validators=`, `default=` or `through=` entry can hold a module
  path, and does have to follow the module.

## Decisions that look like mistakes

- **The Django floor is 4.2 because of `transaction.on_commit(robust=True)`.** Without it, one
  best-effort receiver that raises cancels every later callback of the same transaction, and
  the other receivers' work is lost.
- **The relay refuses to start where the database cannot skip locked rows.** Everything else
  works on SQLite.
- **"Now" is `django.utils.timezone.now()`, and a datetime an application hands in goes through
  `utils.in_project_time`.** Mixing an aware value with a naive one raises only under the other
  `USE_TZ`, so the default test run does not find it.
- **`django.contrib.auth` is required.** The event's `actor` is a foreign key to
  `AUTH_USER_MODEL`.
- **Read `self.event`, not `self.event_id`.** ty cannot see the attribute Django adds
  (astral-sh/ty#1018), and django-stubs does not help. A list that shows it needs
  `select_related`. If only the id will do, declare a bare annotation beside the field, not an
  ignore.

## Tests

- **Every guarantee has a test that fails when the guarantee is removed**: delete
  `robust=True`, or replace the leased claim with a plain update, and a test goes red.
- **A concurrency test uses two threads, real connections and `transaction=True`.** Skip it
  with the `skip_locked_backend` fixture, not a `skipif` that reads `connection.features`: on
  MySQL that queries the server while tests are collected, and the whole module errors.
- A test whose result depends on the database says so. One that passes only because SQLite
  refuses something can hang on Postgres.
- SQLite is where coverage is measured. The server jobs run with `--cov-fail-under=0`, because
  some lines run only where locks cannot be skipped.
- Patch a name in the module that looks it up, such as `delivery.deliver_pending`, not in
  `delivery.deliver`, which only re-exports.
- The test settings install the real admin on purpose: whether Django discovers
  `django_domain_events/admin/` is part of what is tested.

## Types

- `Any` only for what has no type to name: Django's own `Any`, a setting, an event's payload.

## Releasing

- A merge to `main` publishes only when the version in `version.py` has no tag yet. A release
  is a PR from `release/X.Y.Z` that includes `make release-bump VERSION=X.Y.Z`; CI checks the
  version only on a branch with that name.
- If any step of a release fails, re-run the job. Once the tag exists, a re-run on the tagged
  commit skips the upload and does the rest. Never push the tag by hand: it stands for a
  finished upload, so the re-run would never make one.
- PyPI trusts the workflow file `release.yml` and the environment `pypi` by name. Renaming
  either breaks the next release, and no check here fails first.
