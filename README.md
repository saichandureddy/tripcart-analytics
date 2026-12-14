# TripCart Analytics

An end-to-end analytics pipeline for **TripCart**, a fictional online travel
company that sells trips (hotels and flights) and travel gear from one website.
Data is extracted from an operational database, website clickstream files and
a currency API, loaded into a Postgres warehouse, modelled with dbt into a
tested star schema, orchestrated daily with Airflow, and (next) served to Power BI.

> **Status:** milestones 1 to 5 of 7 are done. The platform runs in Docker,
> three incremental loaders land the data in `raw`, and dbt turns it into a
> tested star schema with SCD Type 2 snapshots and an incremental clickstream
> model. Airflow runs the whole pipeline every day, with dbt triggered by the
> data itself. A Power BI dashboard and CI are next (see [Roadmap](#roadmap)).

## What's built so far

- **Ingestion (Python):** three loaders that only load what is new. App tables
  use an `updated_at` watermark and upsert on the primary key, click files are
  tracked by name, and FX rates come from a live REST API with retries. Data
  and watermark are written in one transaction, so a rerun adds 0 rows. 20
  pytest tests cover reruns, updates, schema drift, failed loads and API timeouts.
- **Transformation (dbt Core on Postgres):** 21 models in three layers
  (staging, intermediate, marts) and a star schema of 3 dimensions and 5 fact
  tables. All money is converted to USD at the transaction date.
- **Data quality:** `dbt build` passes 184 nodes (models, snapshots and data
  tests): keys, relationships between facts and dimensions, accepted values,
  business rules such as "a payment belongs to exactly one booking or order",
  plus source freshness checks.
- **History and scale:** SCD Type 2 snapshots of customers and products, used
  for a point-in-time join (a booking gets the customer's loyalty tier *at the
  time it was made*). The clickstream model is incremental, so a daily run only
  processes new events.
- **Orchestration (Airflow 3 + Astronomer Cosmos):** a daily ingest DAG runs
  the simulator and the loaders. When loading succeeds it updates a data
  Asset, which triggers the dbt DAG (data-aware scheduling, no fixed times).
  Cosmos turns every dbt model and snapshot into its own run-then-test task,
  so a failed test stops only the models downstream of it and the marts keep
  the last good data. Tasks retry twice, and dbt runs never overlap.
- **Documentation:** every mart and its columns are described, and `make docs`
  serves the dbt docs site with the lineage graph.

### Numbers from the warehouse

From the build at the end of milestone 3 (the counts grow each time the
simulator runs):

| What | Count |
|---|---|
| Raw click events → unique after dedup | 261,343 → 258,723 |
| Web sessions (`fct_sessions`) | 100,768, about 10% with a purchase, 42% logged in |
| Customers (`dim_customers`) | 2,607, after merging 16 duplicate sign-ups |
| Trip bookings (`fct_bookings`) | 4,128, of which 732 cancelled |
| Shop orders / order lines | 6,151 / 10,319 |
| Payments, incl. refunds (`fct_payments`) | 11,167 |

### A finding from reconciling payments

305 bookings had no successful charge. Before calling that a bug, I traced
them: 143 were cancelled before payment was taken, and 162 are upcoming
"pay later" trips that are charged 7 days before travel. No completed trip is
unpaid, and every one of the 589 paid cancellations was refunded. The marts
now make that check a single query.

## Architecture

```
 SOURCES                      ORCHESTRATION                  WAREHOUSE (Postgres)                  SERVING
 ┌────────────────────┐                                     ┌──────────────────────────────┐
 │ App DB (Postgres)  │──┐                                  │ raw → staging → intermediate │
 │ bookings, orders   │  │     ┌───────────────────┐        │        → marts (star schema) │     ┌──────────┐
 ├────────────────────┤  ├────▶│ Airflow           │───────▶│ snapshots (SCD Type 2)       │────▶│ Power BI │
 │ Clickstream JSON   │  │     │ Python loaders,   │        └──────────────────────────────┘     └──────────┘
 │ (MinIO, S3 API)    │──┤     │ then dbt (Cosmos) │                     ▲
 ├────────────────────┤  │     └───────────────────┘                     │ dbt builds and tests
 │ FX rates REST API  │──┘                                               │ the models in place
 └────────────────────┘
```

Airflow runs the loaders and then dbt every day (see
[Orchestrate with Airflow](#orchestrate-with-airflow)). The `make` commands
still work for running a single step by hand.

## What runs locally

`docker compose` starts nine containers. Two of them are one-off setup jobs that exit
once they are done.

| Service | What it is | Open it at |
|---|---|---|
| `postgres-app` | TripCart's operational database, the source system | `localhost:5433` |
| `postgres-dwh` | The analytics warehouse, with one schema per layer | `localhost:5434` |
| `minio` | S3-compatible file storage for clickstream files | API `localhost:9000`, console http://localhost:9001 |
| `airflow-apiserver` | Airflow's web UI and REST API | http://localhost:8080 |
| `airflow-scheduler` | Decides what runs when, and runs the tasks | |
| `airflow-dag-processor` | Reads the DAG files in `airflow/dags` | |
| `airflow-db` | Airflow's own metadata database | |
| `minio-init` | One-off: creates the clickstream bucket | |
| `airflow-init` | One-off: sets up Airflow's tables and admin login | |

## Getting started on Windows

The project runs inside **WSL 2** (a real Linux system inside Windows). Docker,
`make` and the shell scripts all behave the same there as on a Linux server or
in CI, which is the point.

### 1. One-time setup

1. **Install Ubuntu for WSL** if you don't have it yet. Docker Desktop adds
   its own `docker-desktop` distribution, but that one is only for Docker's
   internal use, not for working in. In PowerShell, run:
   ```powershell
   wsl --list --verbose          # is "Ubuntu" listed?
   wsl --install -d Ubuntu       # if not, install it
   wsl --set-default Ubuntu      # make it the default instead of docker-desktop
   ```
   The first time Ubuntu opens, it asks you to pick a Linux username and
   password. The password is for `sudo`, so remember it.
2. **Open Docker Desktop** and wait until it says *Engine running*.
3. In Docker Desktop, go to **Settings → Resources → WSL integration**, turn on
   your Ubuntu distribution, and click *Apply & restart*. This lets the
   `docker` command work inside WSL.
4. Still in Settings, check **Resources → Advanced** (or your `.wslconfig`)
   gives WSL at least **4 GB of memory**. The whole stack uses about 1.2 GB
   when idle, and Airflow needs headroom when it runs tasks.
5. Open the **Ubuntu** app from the Start menu (this is your WSL terminal) and
   install the two small tools the project uses:
   ```bash
   sudo apt update && sudo apt install -y make git
   docker --version   # should print a version, not "command not found"
   ```

### 2. Get the code

Clone the repo **inside the Linux file system** (your home folder, `~`), not
under `/mnt/c/...`. Files on the Windows drive are many times slower for
Docker and can break file permissions.

```bash
mkdir -p ~/code && cd ~/code
git clone https://github.com/<your-username>/tripcart-analytics.git
cd tripcart-analytics
```

To edit the files in VS Code, run `code .` from this folder. It opens VS Code
on Windows, connected to WSL.

### 3. Create your `.env`

All passwords and ports live in a `.env` file that never goes into Git.
`.env.example` is the template that does.

```bash
make env
```

This copies `.env.example` to `.env` and generates Airflow's secret keys.
Open `.env` and replace every `change_me_...` password with your own (letters,
digits and underscores only).

### 4. Start the platform

```bash
make up
```

The first run downloads the images and builds the Airflow image, which takes
5 to 10 minutes. Later starts take about a minute. The command returns once
every service reports healthy.

### 5. Check it works

```bash
make check
```

You should see nine `OK` lines. Then:

1. Open http://localhost:8080 and log in with `AIRFLOW_ADMIN_USER` and
   `AIRFLOW_ADMIN_PASSWORD` from your `.env`.
2. Find the **platform_smoke_test** DAG, switch it on with the toggle, and
   press the ▶ *Trigger* button.
3. All four tasks should turn green. Each one connects to one part of the
   platform (app DB, warehouse, MinIO, dbt), so a red task tells you exactly
   which part is broken. Click a task, then *Logs*, to see what it printed.
4. Open the MinIO console at http://localhost:9001 (log in with
   `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`) and you will see the empty
   `tripcart-clickstream` bucket.

To connect a SQL client (DBeaver, pgAdmin, or later Power BI) to the
warehouse, use host `localhost`, port `5434`, and the `DWH_DB_*` values from
`.env`.

## Run the pipeline

With the platform up (`make up`), generate data and load it:

```bash
make simulate   # TripCart's website "runs": first time, 90 days of history (about a minute)
make load       # copy app tables, click files and FX rates into the warehouse's raw schema
make status     # row counts, watermarks and the last loader runs
```

Run `make load` a second time and `make status` again: the row counts stay
the same, because every loader only loads what is new. Run `make simulate`
later in the day and `make load` picks up just the new activity.

### The sources

| Source | What the simulator writes | Loader | Lands in |
|---|---|---|---|
| App database (`postgres-app`) | customers, products, bookings, shop orders, order items, payments | `ingestion/app_db_incremental.py`: rows changed since the `updated_at` watermark, upserted on the primary key | `raw.app_*` |
| Clickstream (MinIO) | JSON Lines files of page views, searches, carts and purchases, one folder per arrival hour | `ingestion/clickstream_files.py`: files not seen before, each loaded in one transaction | `raw.clickstream_events` |
| FX rates ([Frankfurter](https://frankfurter.dev) API) | nothing, these are real | `ingestion/fx_rates_api.py`: daily EUR rates for USD, GBP and INR, retried with backoff | `raw.fx_rates` |

The loaders' own bookkeeping (runs, watermarks, loaded files, rejected lines)
lives in the `meta` schema, so `raw` holds only source data.

### Deliberate mess

`raw` is kept exactly as it arrived. The simulator builds in problems for the
dbt layer to clean up, all tunable in `simulator/config.toml`:

- about 1% of click events are sent twice (same `event_id`)
- about 3% of click events arrive 1 to 48 hours late, in a later hour's file
- halfway through the history, click events rename `currency` to `currency_code` (schema drift)
- emails with stray capitals and spaces, phone numbers that are NULL or empty strings
- a few customers who signed up twice with differently cased emails
- order statuses that move from `placed` to `shipped` to `delivered`, sometimes `refunded`, over days
- bookings that are cancelled and refunded, failed card payments that are retried

### Tests

```bash
make test
```

The tests check the guarantees that matter: running a loader twice adds no
rows, a changed source row is updated rather than duplicated, a new source
column appears in raw, a failed load leaves nothing half-written, and the FX
loader survives timeouts. They run against throwaway databases, so your data
is never touched.

## Transform with dbt

dbt runs inside the Airflow image (dbt Core 1.x with the Postgres adapter).
After `make load`:

```bash
make dbt cmd="build"   # run every model and snapshot, and every test, in dependency order
make docs              # build the docs site and open it at http://localhost:8081
```

### The layers

| Layer | Schema | What happens there |
|---|---|---|
| Staging (8 views) | `staging` | One model per source table: rename, cast, clean emails and phone numbers, read the JSON click events, handle the `currency` → `currency_code` drift, drop duplicate events |
| Intermediate (5 views) | `intermediate` | Merge duplicate customers, build sessions from click events, total up orders, turn EUR-based FX rates into USD rates and carry the last known rate forward on days the API has none yet |
| Marts (8 tables) | `marts` | The star schema: `dim_customers`, `dim_products`, `dim_date`; `fct_bookings`, `fct_shop_orders`, `fct_order_items`, `fct_payments`, `fct_sessions` |
| Snapshots | `snapshots` | `customers_snapshot` and `products_snapshot`, SCD Type 2 history of loyalty tier, contact details and prices |

A few design choices worth knowing:

- **Facts start from their grain table and LEFT JOIN the lookups**, so a
  missing customer or FX rate shows up in a test instead of silently dropping rows.
- **Reporting currency is USD.** Product list prices stay in EUR in
  `dim_products`; amounts are converted in the facts at the rate of the
  transaction date, with a flag when a carried-forward rate was used.
- **`stg_clickstream_events` is incremental:** each run only reads rows loaded
  after the newest one already in the table, and skips event ids it has
  already seen (`not exists`, which was much faster than `not in`).
- **Bookings before the first snapshot get loyalty tier `unknown`** rather than
  a guessed value.

## Orchestrate with Airflow

Two DAGs in `airflow/dags/` run the pipeline without anyone typing a command:

```
 every day 00:00 UTC
        │
        ▼
 tripcart_ingest:  simulate ──▶ load ──(updates Asset "tripcart_raw")──▶ tripcart_dbt
                                                                         21 models + 2 snapshots,
                                                                         each run, then tested
```

| DAG | Schedule | What it does |
|---|---|---|
| `tripcart_ingest` | `@daily` | `simulate` generates new activity, then `load` runs the three loaders. `load` declares the `tripcart_raw` Asset as its output. |
| `tripcart_dbt` | the `tripcart_raw` Asset | Built with Astronomer Cosmos from the dbt project: one task group per model or snapshot (run, then test), 66 tasks in about 7 minutes |
| `platform_smoke_test` | manual | Checks that Airflow can reach every service |

To try it: open http://localhost:8080, switch on both DAGs, and press ▶ on
`tripcart_ingest`. When `load` finishes, `tripcart_dbt` starts by itself with
Run Type *Asset Triggered*.

Design choices:

- **Data-aware scheduling.** dbt waits for the data, not for a clock, so it
  never runs on a half-finished load.
- **Run, then test, per model.** A failed test marks everything downstream
  `upstream_failed`, so bad data never reaches the marts.
- **Tests with two parents get their own task.** A relationships test between
  two models waits for both. Without this, a test ran while Postgres had
  dropped a dependent view during a rebuild (`relation does not exist`).
  Cosmos settings: `should_detach_multiple_parents_tests=True` and
  `TestIndirectSelection.CAUTIOUS`.
- **Retries and no overlap.** Every task retries twice, 5 minutes apart, and
  `max_active_runs=1` stops two dbt runs from rebuilding the same views at once.
- **Trade-off:** one task per model gives clear failures and retries per
  model, at the cost of starting a dbt process per task (about 7 minutes
  against one `dbt build`).

## Everyday commands

Run `make` on its own to list these.

| Command | What it does | The plain Docker command behind it |
|---|---|---|
| `make up` | Start everything and wait until healthy | `docker compose up -d --build --wait` |
| `make down` | Stop everything, keep the data | `docker compose down` |
| `make ps` | Show each container and its health | `docker compose ps -a` |
| `make logs` | Follow all logs (Ctrl+C to stop) | `docker compose logs -f` |
| `make check` | Test that every service is reachable | `./scripts/check_stack.sh` |
| `make psql-dwh` | SQL prompt on the warehouse (`\dn` lists schemas, `\q` quits) | `docker compose exec postgres-dwh psql ...` |
| `make psql-app` | SQL prompt on the app database | `docker compose exec postgres-app psql ...` |
| `make simulate` | Generate TripCart activity since the last run | `docker compose exec airflow-scheduler python -m simulator` |
| `make load` | Run the three loaders into `raw` | `docker compose exec airflow-scheduler python -m ingestion all` |
| `make status` | Row counts, watermarks and recent loader runs | `... python -m ingestion status` |
| `make test` | Run the tests | `... python -m pytest` |
| `make dbt cmd=build` | Build and test every dbt model and snapshot | `... dbt build` |
| `make dbt cmd=debug` | Run any dbt command (here: check the connection) | `... dbt debug` |
| `make docs` | Build the dbt docs and serve them at http://localhost:8081 | `... dbt docs generate` and `dbt docs serve` |
| `make clean` | Stop and **delete all data** for a fresh start | `docker compose down -v` |

## Troubleshooting

- **`docker: command not found` in WSL:** Docker Desktop isn't running, or WSL
  integration is off for Ubuntu (step 1.3), or the
  terminal you opened is not Ubuntu (step 1.1).
- **`port is already allocated`:** something else on your laptop uses that
  port, often a locally installed Postgres. Change the port in `.env` (for
  example `DWH_DB_PORT=5435`) and run `make up` again.
- **A container keeps restarting:** run `docker compose logs <service>`, for
  example `docker compose logs airflow-scheduler`, and read the last lines.
- **You changed a password in `.env` after the first start:** Postgres only
  reads its password when the volume is first created. Run `make clean`, then
  `make up`. This deletes the data, which is fine at this stage.
- **Airflow is slow or containers get killed:** give WSL more memory (step 1.4).
- **`make simulate` says `service "airflow-scheduler" is not running`:** start
  the platform first with `make up`.
- **A DAG doesn't appear in the Airflow UI:** look for a red *import error*
  banner at the top of the DAG list, which shows the Python error. The dbt DAG
  can take a minute or two to appear, because Cosmos reads the dbt project first.
- **`tripcart_dbt` never starts after ingest:** check that the DAG is switched
  on and that both files use exactly the same Asset name, `tripcart_raw`.
- **The `fx` loader fails:** it needs internet access to reach
  api.frankfurter.dev. The other two loaders still run. `make status` and the
  `error` column of `meta.load_runs` show what went wrong; just run `make load`
  again later.

## Repo layout

```
tripcart-analytics/
├── docker-compose.yml        # every service, its settings and health checks
├── Makefile                  # short commands: make up, make check, ...
├── .env.example              # template for .env (the real .env is never committed)
├── requirements.txt          # Python packages, shared by your laptop and Airflow
├── simulator/                # generates TripCart's app data and clickstream files
│   ├── config.toml           # volumes, behaviour and mess rates
│   └── reference/            # product catalog
├── ingestion/                # one loader per source, writing to the raw schema
├── tests/                    # pytest tests for the loaders and simulator
├── dbt/
│   ├── models/staging/       # one cleaned view per source table, plus sources and freshness
│   ├── models/intermediate/  # dedup, sessions, order totals, FX rates in USD
│   ├── models/marts/         # star schema: dimensions and facts, with tests and docs
│   ├── snapshots/            # SCD Type 2 history of customers and products
│   └── tests/                # custom (singular) data tests
├── airflow/
│   ├── Dockerfile            # official Airflow image + Cosmos; dbt in its own virtualenv
│   └── dags/                 # tripcart_ingest, tripcart_dbt (Cosmos), platform_smoke_test
├── warehouse/init/           # SQL that creates the warehouse schemas on first start
├── scripts/                  # make env and make check
└── docs/decisions.md         # why each tool and setting was chosen
```

## Roadmap

1. **Local platform** (done): Docker Compose with app Postgres,
   warehouse Postgres, MinIO and Airflow
2. **Data simulator and Python loaders** into the `raw` schema (done)
3. **dbt staging, intermediate and marts models** (done)
4. **Data quality tests, snapshots, incremental models and docs** (done)
5. **Airflow DAGs running ingestion and dbt through Astronomer Cosmos** (done)
6. Power BI dashboard on the marts (next)
7. CI with GitHub Actions and the final write-up
