# Test Strategy

How tests are organized across the repo, how to run them, and the conventions we hold.

## Suites

| Suite | Location | Needs |
|---|---|---|
| **dcpy unit (per package)** | `python/*/test/` | Mocked externals (`moto` for S3/AWS), **no repo secrets**; each package synced **in isolation** in CI — see [Isolated packages](#isolated-packages-package-boundaries) |
| **dcpy integration** | `apps/dcpy_integration_tests/` | Live infrastructure (Postgres, SFTP, S3) and real credentials, loaded from 1Password in its own CI job (`pytest_dcpy_integration`); its own `pyproject.toml` declares exactly which dcpy-* packages it needs, so it gets a scoped sync (`uv sync --package dcpy_integration_tests`) like the unit suites, despite spanning packages by design |
| **stack** | `apps/stack/tests/` | The local stack (Dagster, gateway, Postgres, SFTP) up in Docker; tests drive it from the host. See [apps/stack/README.md](../apps/stack/README.md#tests) |
| **product / app** | `products/*`, `apps/qa/` | Per-product; matrix-driven |

## Test tiers: smoke and comprehensive

The stack and dcpy integration suites have two tiers:

- **Smoke** (the default): one round trip per Dagster job, sensor and schedule, and per
  integration path. Every PR runs it (`-m "not comprehensive"`).
- **Comprehensive** (`@pytest.mark.comprehensive`): the thorough round trips: migrations up and
  down revision by revision, an ingest's early exit and out-of-order versions, a second schedule
  tick, the grid at several `ahead`s, dry runs. A test that covers both usually takes a
  `thorough` parameter, its `True` case marked comprehensive.

Where the comprehensive tier runs:

| Suite | Runs it |
|---|---|
| stack | `full_tests.yml`: nightly, by hand (workflow_dispatch), and on a PR labeled `full-tests` (on labeling and each push). Also before main pushes a new de-apps image (`azure_acr_publish.yml`, every test) |
| dcpy integration | `test.yml` on pushes to main and ar-cutover, by hand, and on a PR labeled `full-tests` (from its next push) |

GitHub fires `schedule` only from the default branch, so there's no nightly run from a long-lived
branch such as ar-cutover until it's merged; use the label or workflow_dispatch there.

Locally:

```bash
apps/stack/test.sh                           # both tiers
apps/stack/test.sh -m "not comprehensive"    # what a PR runs
apps/stack/test.sh -m comprehensive
```

### dcpy unit tests (`python/*/test/`)

dcpy is a uv workspace: each package under `python/*/` (`dcpy-utils`, `dcpy-connectors`,
`dcpy-lifecycle`, …) has its own `test/` directory mirroring its own source tree, its own
`conftest.py`, and its own `[dependency-groups] dev` with exactly the test deps it needs. Externals
are mocked — S3/AWS via `moto` (`mock_aws`, set up per package's `conftest.py`, which also sets
`RECIPES_BUCKET` / `PUBLISHING_BUCKET`).

For day-to-day local work, sync the whole workspace once and run any package's tests against it:

```bash
uv sync --all-packages
uv run --no-sync pytest python/lifecycle/test
```

That's convenient, but it's also permissive: with every package installed into one shared venv, a
package's tests can pass by accidentally importing a sibling that was never declared as a real
dependency. See [Isolated packages](#isolated-packages-package-boundaries) below for how CI catches
that for real.

The **product-metadata tests** (`python/product-metadata/test/`) read from the in-repo
`product-metadata/` directory by default — no extra setup required. See
[dcpy/README.md → Testing](./dcpy/README.md#testing).

### Isolated packages (package boundaries)

The package split itself is what's enforced — there's no separate import-linter config to run.
Each package declares the dcpy packages it actually depends on in its own `pyproject.toml`, and
`uv sync --package dcpy-X` installs **only** `X` and its declared dependencies, pruning everything
else out of the venv. Run that way, an import that reaches a package `X` doesn't depend on fails
outright (`ModuleNotFoundError`) instead of merely triggering a lint warning — that's the boundary
check. Each package also has a `test/test_package_boundary.py` that asserts the packages above it
in the hierarchy raise `ImportError` when synced this way.

Reproduce it locally with:

```bash
bash/run_isolated_tests.sh
```

which syncs and tests each `python/*/` package one at a time, the same way CI's `pytest_dcpy` job
does (see [How CI runs the dcpy suite](#how-ci-runs-the-dcpy-suite) below). **CI will catch a
mistaken boundary import** — a package importing a sibling it doesn't declare as a dependency — as
a test-collection failure on that package's isolated sync, not as a separate lint step. See
[dcpy architecture → Enforcement](./dcpy/architecture.md#enforcement) for the full mechanics and the
currently-known exceptions.

### dcpy integration tests (`apps/dcpy_integration_tests/`)

Require real services (Postgres, SFTP, S3) and real credentials. It spans multiple dcpy packages
by design and isn't owned by any single one, so it lives as its own `apps/*` workspace member (an
"app" in this repo's sense: a `package = false` project with its own `pyproject.toml`, own
dependency list, and its own specific runtime/environment needs — same shape as `apps/qa`) rather
than under `python/`. Its `pyproject.toml` declares exactly the dcpy-* packages it needs
(`dcpy-connectors`, `dcpy-lifecycle[geo]`, `dcpy-services`, `dcpy-utils`), so — despite spanning
packages — it gets a scoped sync just like the per-package unit suites, not the whole workspace.
CI runs it in its own job (`pytest_dcpy_integration`, separate from the unit suite's `pytest_dcpy`
— see [How CI runs the dcpy suite](#how-ci-runs-the-dcpy-suite)) inside the dev container stack
(`de`, `postgis`, `sftp-server`) started via `docker compose`. To run it locally, start the dev
container and run:

```bash
uv sync --package dcpy_integration_tests
uv run --no-sync pytest apps/dcpy_integration_tests -v -s
```


### Product / app suites

Defined as a matrix in [`.github/workflows/data/pytest.yml`](../.github/workflows/data/pytest.yml)
(e.g. `zap`, `ceqr`, `qa`), each a `pytest` invocation run by `test_helper.yml`.

## Conventions

- **Coverage:** branch coverage measured **per package** (`--cov=python/<pkg>`, own
  `COVERAGE_FILE`, own `coverage-<pkg>.xml`), each uploaded to Codecov under its own `dcpy-<pkg>`
  flag — Codecov aggregates those into an overall total automatically. Scoping by package (rather
  than the whole `dcpy` namespace) keeps "covered by this package's own tests" from blending with
  "incidentally executed by a downstream consumer's tests". `dcpy-utils` (a foundation) targets
  **>90%** — alter with care.
- **Strict markers:** `addopts = "--strict-markers"` — every marker must be declared in
  `[tool.pytest.ini_options].markers`. The custom markers are `end_to_end`, used to split fast
  vs. slow runs in the **`template` product suite** (`-m 'not end_to_end'` / `-m 'end_to_end'`;
  declared but unused inside `python/*/test`), and `comprehensive`
  ([Test tiers](#test-tiers-smoke-and-comprehensive)).
- **`xfail_strict = true`:** an `xfail` that unexpectedly passes is a failure — keep xfails honest.
  A known package-boundary deviation, if one comes back, is tracked the same way: an
  `xfail`-marked `test_package_boundary.py` case that starts passing means the coupling was fixed
  and the marker should come off.
- **New processing functions need a test.** When you add an ingest processing step or similar
  reusable function, add a unit test for it.
- **Don't introduce flaky tests** into `python/*/test` or `apps/dcpy_integration_tests`.

## How CI runs the dcpy suite

`test_helper.yml` splits this into two jobs, on purpose: **`pytest_dcpy`** (the unit
suites, fully mocked) gets **no repository secrets at all**, while **`pytest_dcpy_integration`**
(real Postgres/SFTP/S3) loads them via 1Password. That split is a security boundary, not just an
organizational one: GitHub withholds repo secrets from Dependabot-triggered `pull_request` runs by
default, so a Dependabot PR bumping a `python/*/pyproject.toml` dependency can still get a real
signal from the unit suite; `pytest_dcpy_integration` explicitly skips for `dependabot[bot]`
instead of failing on a missing `OP_SERVICE_ACCOUNT_TOKEN` it can never have. Don't add a secret to
`pytest_dcpy` — if new test code needs one, that code belongs in
`apps/dcpy_integration_tests/` instead.

`pytest_dcpy` runs inside the `de` dev container (no `postgis`/`sftp-server` — nothing in it talks
to real infra). Roughly:

```bash
# main unit suite: each package synced and tested in isolation (uv sync --package dcpy-<pkg>),
# one invocation per package. data, gde, lifecycle, and utils also need --extra geo: GDAL/geosupport-backed functionality (e.g.
# dcpy.data.compare's spatial comparisons, dcpy.lifecycle.ingest.validate's gpd.GeoDataFrame
# usage) lives behind each package's own optional "geo" extra rather than a hard dependency.
for pkg in connectors data gde geospatial lifecycle product-metadata services utils; do
  uv sync --package "dcpy-$pkg" [--extra geo]
  uv run --no-sync pytest "python/$pkg/test" --cov="python/$pkg" --cov-report="xml:coverage-$pkg.xml"
done
```

`pytest_dcpy_integration` runs inside the `de` dev container with `postgis` and `sftp-server`
services, after loading secrets:

```bash
# apps/dcpy_integration_tests's own pyproject.toml declares exactly what it needs, so this is a
# scoped sync too, despite spanning packages by design
uv sync --package dcpy_integration_tests
uv run --no-sync pytest apps/dcpy_integration_tests ...
```

> [!NOTE]
> Every package's `test/conftest.py` carries the same internet guard (`ensure_no_callouts`), which
> only replaces Python's `socket.socket`, so it can't see connections opened from C extensions —
> libpq, gdal. A unit test reaching live infrastructure through those will pass the guard; keep
> such tests in `apps/dcpy_integration_tests/` rather than relying on the guard to catch them.

## Known gaps

- The `end_to_end` marker is declared globally but only exercised by product suites — consider
  documenting or scoping it if more suites adopt it.
