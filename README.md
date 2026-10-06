# Kings Ops Lakehouse

A Databricks lakehouse for the business operations of the Las Vegas Kings — a
fabricated MLB expansion franchise playing its first season in 2027. It takes
ticketing, gate-scan, concession and back-of-house data for 81 home dates,
lands it in Unity Catalog, and carries it through bronze toward a gold star
schema for the questions a club with no prior season still has to answer:
what to price a seat at, how many staff to call in, and what a fan in the
building is actually worth.

Everything here is invented. No league, club, vendor or venue data is used.

The point of the repository is not the baseball. It is a lakehouse built with a
testable core: configuration, data contracts and business logic live in plain
Python that runs on a laptop, so most of the platform can be verified without a
cluster or a workspace login.

## What exists today

| Area | State |
|---|---|
| Bundle: `dev` / `stg` / `prd` targets, schemas, volumes, jobs | built |
| Layered config loader (`src/kings_ops/config.py`) | built |
| Data contracts for five sources (`src/kings_ops/contracts/`) | built |
| Bronze streaming ingestion with quarantine (`pipelines/bronze/`) | built |
| Deterministic local data fixture (`src/kingsgen/`, `data/seed/`) | built |
| Silver conforming, CDC merge, SCD2 | not yet built |
| Gold star schema, metric views, governance, serving app | not yet built |

`src/kings_ops/transforms/`, `io/`, `quality/` and `observability/` are declared
package placeholders, not implementations.

## Architecture

Ten fabricated source systems, registered in `conf/base.yml`, deliver files —
JSON, CSV, Parquet — into one Unity Catalog Volume per environment. Bronze reads
that Volume with Auto Loader for the sources that produce files continuously and
`COPY INTO` for the ones that do not, stamps provenance columns onto every row,
and splits each source
against its declared contract: conforming rows to a bronze table, violations to
a parallel quarantine table, so the two always reconcile to the source count.
Silver will conform and deduplicate, resolving CDC ordering by source sequence
rather than commit timestamp; gold will serve a star schema over a SQL
warehouse. Layers are schemas (`landing`, `bronze`, `silver`, `gold`,
`quarantine`, `ops`); environments are catalogs (`kings_dev`, `kings_stg`,
`kings_prd`); every resource reads its catalog from a bundle variable, so no
catalog name is hardcoded anywhere in the repository. Business logic is meant to
live in plain Python modules and pure DataFrame functions, with notebooks and
pipeline files as thin wrappers that read parameters, call a function, and
write.

## Three decisions worth defending

### 1. The library imports no Databricks SDK and no PySpark

Configuration and contracts are plain Python dataclasses that validate
themselves on construction. A contract emits a Spark DDL *string*, which Spark
accepts anywhere a `StructType` is accepted, so the contract layer gets
enforcement without the import. The result is that 105 tests — config
precedence, identifier validation, contract invariants, fixture determinism and
referential integrity — run in about 40 seconds on a laptop with no cluster, no
workspace and no credentials.

*The alternative that lost:* reading `dbutils.widgets.get("catalog")` inline
across notebook cells, with correctness checked by running the pipeline. That
cannot be tested before deploy, fails at runtime with a `KeyError` instead of at
load time with a message naming the bad key, and makes every check a paid Spark
run. A workspace integration test as the primary gate loses for the same
reason: it needs long-lived secrets, takes minutes, and cannot run on a fork's
pull request at all.

### 2. Environments are catalogs, not workspaces

`kings_dev`, `kings_stg` and `kings_prd` are three catalogs in one metastore.
Bundle targets override a `catalog` variable; nothing else changes between
environments.

*The alternatives that lost:* a workspace per environment is the textbook answer
and is simply unavailable here — Databricks Free Edition permits one workspace
and one metastore per account. Rather than treat that as a wall, the constraint
is absorbed into a discipline that is the transferable part anyway: because no
module builds a three-part table name by string concatenation, moving to
workspace-per-environment later is a configuration change rather than a rewrite.
A schema-per-environment scheme inside one catalog also loses, because schema is
already the medallion-layer axis; reusing it for environments collapses two
independent dimensions and leaves nowhere clean to hang environment-level
grants.

### 3. Rejected rows are quarantined and reconciled, and the policy for unexpected columns is set per source

One streaming view tags each row valid or invalid against its contract. Two
tables then read that view with opposite predicates, so a row lands in bronze or
in quarantine and the counts add up to what the source sent. Separately, each
source declares what an unknown column means: gate scans use `rescue`, because
scanner firmware shipped a new field mid-season and failing a stream over that
would be an outage caused by a non-event; ticketing CDC uses
`failOnNewColumns`, because a new column there means the operational schema
moved underneath us, and writing subtly wrong data into silver is worse than
stopping.

*The alternatives that lost:* dropping invalid rows satisfies the pipeline and
silently loses data, which is the exact failure contracts exist to prevent.
Failing the pipeline on every violation is a control that gets switched off
within a month of real traffic — which is why warn and fail thresholds are
separate values in `conf/`, tunable per environment without a code change. And a
single global evolution policy has to be wrong for one of the two cases above:
strict enough for CDC means the scan stream dies on a firmware release.

## Running it locally

Requires Python 3.10 or newer. No Databricks account is needed for anything in
this section.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest                      # 105 tests, no cluster, about 40 seconds
```

`data/seed/` holds a committed fixture — one 81-date season of games, ticket
scans, concession transactions, staffing shifts, parking sessions and incident
reports, written as both CSV and Parquet, with a manifest recording row counts,
columns and the CSV hashes. Regenerate or verify it:

```bash
python scripts/generate_seed_data.py            # rewrite data/seed
python scripts/generate_seed_data.py --check    # verify, write nothing, exit 1 on drift
```

The fixture is committed rather than built on demand so that every developer and
every test run reads the same bytes, and so a generator change shows up as a
reviewable manifest diff in the pull request that caused it. It also carries
planted defects on purpose — 120 transactions timestamped before their game, 80
duplicate transaction ids from a point-of-sale retry, a stand that goes offline
mid-game and backfills 24 rows at one instant, 97 shifts with a null staff id, a
78-minute rain delay splitting one game's arrival curve. None of them is marked
with a flag column, because a fixture that labels its own defects tests the
label instead of the detector.

That fixture is for tests on a laptop. The landing zone a deployed pipeline
reads is produced separately, in the workspace, by the `bootstrap` job running
`tools/generate_source_data.py` against the ten registered sources. The two
generators use distinct game-id formats so their output cannot be silently
joined.

Deploying to a workspace is a separate exercise with its own prerequisites:

```bash
databricks bundle validate --target dev
databricks bundle deploy --target dev
databricks bundle run bootstrap --target dev
```

See `docs/SETUP_RUNBOOK.md` for account setup, authentication and the first
deploy.

## Continuous integration

`.github/workflows/pr-validate.yml` gates every pull request to `main` with four
checks:

1. `ruff check` and `ruff format --check` over `src tests tools`
2. `mypy` over `src`
3. `pytest tests/unit` with a coverage floor of 80% on `kings_ops`
4. `databricks bundle validate` for *all three* targets, not just the default —
   a broken `prd` override is caught in the pull request that introduces it
   rather than on release day

Checks 1–3 need nothing but a Python interpreter, and within the static-analysis
job they run cheapest first, so a formatting error costs seconds instead of
minutes. Check 4 is the only one that needs workspace credentials.
`.github/workflows/deploy.yml` deploys `stg` on merge to `main` and `prd` only
from a semver tag behind a GitHub environment approval, running the smoke job
after each — because a deploy that is never exercised proves only that the YAML
parsed.

Two known gaps, neither affecting the test suite. `ruff` is not clean: 85
lint findings and 14 files that `ruff format` would rewrite, most of both in
`tools/generate_source_data.py`. And `mypy`'s declared `python_version` is older
than the interpreter it is run under, which makes it fail while parsing
third-party type stubs rather than while checking this code.

## Deliberately out of scope

- **Real league data.** The club, ballpark, schedule and opponents are
  fabricated. Real league data carries redistribution terms, and a public
  repository is publication.
- **Baseball operations.** No scouting, player performance or roster data. The
  platform serves the business side: ticketing, concessions, parking,
  sponsorship, staffing.
- **Wall-clock performance benchmarks.** Serverless compute offers no cluster
  sizing and one shared warehouse under a fair-usage quota, so wall-clock
  numbers measured there are noise. Performance work is argued from query plans
  and Delta statistics — files pruned, bytes scanned, partitions skipped.
- **Tests that need a cluster.** Anything requiring a live workspace is marked
  `integration`; the pull-request gate runs `tests/unit`, which a contributor
  with no Databricks account can run to completion. A second marker, `spark`, is
  reserved for tests that need a local SparkSession — nothing in the suite
  claims it yet, and nothing in the suite requires `pyspark` to pass.
- **A local Spark installation as a prerequisite.** `pyspark` is an optional
  extra and never a runtime dependency; on a cluster it is supplied by the
  Databricks runtime, and pinning it here is a direct route to shadowing the
  cluster's own Spark with an incompatible local build.
- **Secret management beyond a personal access token.** Service principals are
  account-level objects and Free Edition grants no account console access, so
  OIDC federation is unavailable. In an enterprise workspace this would be a
  service principal with no long-lived secret.

## Further reading

| Document | Contents |
|---|---|
| `docs/architecture/PROJECT_CHARTER.md` | Business scenario, source systems, dimensional model, roadmap |
| `docs/adr/ADR-006-ingestion-method-selection.md` | Auto Loader versus `COPY INTO`, per source, with the rejected alternatives |
| `docs/SETUP_RUNBOOK.md` | Zero to first deploy, step by step |
| `docs/modules/` | Build notes per tranche |
| `conf/base.yml` | Source registry and quality thresholds |
| `databricks.yml` | Bundle targets and the environment variables they override |
