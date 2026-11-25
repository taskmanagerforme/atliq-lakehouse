# AtliQ Commerce — Batch Lakehouse (Capstone Phase 1)

A nightly batch pipeline that copies AtliQ's operational (OLTP) data into a separate analytics
lakehouse, cleans it, and models it into a star schema, so analytics never slows the live shop.

> Phase 2 (speed lane: Kafka, Structured Streaming, Airflow) is in [`../phase2`](../phase2).

Phase 1 runs end to end on Azure with no manual step between the source and Gold:

```mermaid
flowchart LR
    T["Schedule trigger<br/>00:30 IST"] --> ADF
    SQL[("Azure SQL<br/>OLTP")] --> ADF["ADF<br/>pl_nightly_ingest"]
    FILES["CSVs + clickstream<br/>ADLS landing/"] --> ADF
    ADF --> B["Bronze<br/>ADLS Gen2"]
    B -->|abfss| S["Silver<br/>Azure Databricks, Delta MERGE"]
    S --> G["Gold<br/>dbt star schema"]
    G --> A["run_audit + email"]
    ADF -.->|run_dbx_job| S
    G -.->|Parquet export| F["Fabric dashboard"]
```

## Status

| Milestone | Result | Evidence |
|---|---|---|
| M1 OLTP in Azure SQL + simulator | 7 scripts loaded, counts 1008 / 60 / 10000 / 23155 / 8320 | `docs/azure_sql_counts.png` |
| M2 ADF metadata-driven pipeline | One generic pipeline, 5 tables + 2 CSVs + 184 clickstream files, watermarks advanced, schedule trigger at 00:30 IST | `adf/arm_template.json`, `docs/adf/`, `docs/adf_run_detail.png` |
| M3 Bronze → Silver (cleaning, dq_log, MERGE, quarantine) | All 28 §7.7 checkpoints match | `docs/dq_report.md` |
| M4 Gold with dbt (5 tables, 7 views, 37 tests) | PASS=49 WARN=0 ERROR=0 | `atliq_gold/`, [`docs/er_diagram.md`](docs/er_diagram.md) |
| M5 Nightly job, schedule, success + failure email, idempotency | ADF trigger fired on its own on 8 nights out of 8 (18–25 Nov), all succeeded; two runs identical; batches merged with no duplicates | `jobs/nightly_job.json`, `docs/dbx_job_run.png`, `docs/success_email.png`, `docs/adf_scheduled_runs.txt`, `docs/adf/19_monitor_pipeline_runs.png`, `docs/idempotency_proof.jpg` |
| M6 Fabric dashboard | Lakehouse `atliq_gold` + Direct Lake semantic model + report: revenue trend, top categories, top cities, new vs returning, funnel, date/category slicers | `docs/fabric_dashboard.jpg`, `fabric/model.tmdl` |
| M7 CI/CD (GitHub Actions dbt build) | `dbt build --target ci` into throwaway schema `atliq.ci` | `.github/workflows/ci.yml` |

### What runs where

| Piece | Service | Detail |
|---|---|---|
| OLTP source | Azure SQL (Basic) | 5 tables + `etl.control_table` |
| Bronze | ADLS Gen2, container `lakehouse` | Parquet (tables), raw CSV and JSON |
| Orchestration | Azure Data Factory | `pl_nightly_ingest`, trigger `tr_nightly_0030` |
| Silver + Gold | Azure Databricks Premium, Unity Catalog | Catalog `atliq`, managed storage in the same ADLS account (`uc/atliq`) |
| ADLS access | Databricks access connector (managed identity) | Storage credential `atliq_lake_cred`, external location `atliq_lakehouse`; no account keys in notebooks (`docs/external_location_test.jpg`, `docs/adls_direct_read.png`) |
| ADF to Databricks | Linked service `ls_databricks` | ADF's managed identity, no token |
| Compute | Single-node job cluster (`Standard_D4ds_v4`); dbt SQL runs on a serverless SQL warehouse | Cluster exists only during the run |
| Alerts | Databricks job email | On success and on failure |
| Dashboard | Microsoft Fabric (F2) | Paused when not in use |

Two pieces are not part of the nightly chain: the Fabric Lakehouse is loaded from a Parquet export (see below), and the
dbt CI runs against a separate Databricks Free Edition workspace, so it does not depend on the Azure resources.

## The nightly sync, end to end

```
00:30 IST  tr_nightly_0030
  └─ pl_nightly_ingest
       set_run_start_at                      one timestamp for the whole run
       ├─ lookup_control_table → foreach_table (5 in parallel)
       │     if incremental: rows where <watermark_column> > last_loaded_at → bronze/<t>/ingest_date=<run date, UTC>/
       │     else          : whole table → bronze/<t>/  (overwrite)
       │     then etl.usp_update_watermark(<t>, run_start_at)   only if that copy succeeded
       ├─ foreach_csv        2 CSVs, byte for byte
       └─ copy_clickstream   184 JSON files, byte for byte
       all three succeeded → run_dbx_job
             silver → gold_dbt (37 tests) → audit → email
```

Every block is shown in [`docs/adf/`](docs/adf):

| Block | What it does | Screenshot |
|---|---|---|
| `set_run_start_at` | Saves the start time once; watermarks move to this value, never to "now at the end" | [02](docs/adf/02_set_run_start_at.png) |
| `lookup_control_table` | Reads the list of tables and their watermarks | [03](docs/adf/03_lookup_control_table.png) |
| `foreach_table` | Runs the same steps for each table | [04](docs/adf/04_foreach_table.png), [05](docs/adf/05_foreach_table_inside.png) |
| `if_incremental` | Chooses the incremental or full copy from the control table | [06](docs/adf/06_if_incremental.png) |
| `copy_incremental` | Copies only changed rows into that day's folder | [08](docs/adf/08_copy_incremental_source.png), [09](docs/adf/09_copy_incremental_sink.png) |
| `advance_watermark` | Moves the bookmark, only after the copy succeeded | [07](docs/adf/07_advance_watermark.png) |
| `foreach_csv` | Copies the two CSVs unchanged | [10](docs/adf/10_pipeline_parameter_csv_files.png), [11](docs/adf/11_foreach_csv.png) |
| `copy_clickstream` | Copies the JSON unchanged; bad lines are handled in Silver | [15](docs/adf/15_copy_clickstream_source.png), [16](docs/adf/16_copy_clickstream_sink.png) |
| `run_dbx_job` | Starts the Databricks job after all three branches succeed | [12](docs/adf/12_run_dbx_job_general.png), [13](docs/adf/13_run_dbx_job_linked_service.png), [14](docs/adf/14_run_dbx_job_settings.png) |
| `tr_nightly_0030` | Starts the pipeline every night at 00:30 IST | [17](docs/adf/17_trigger_list.png), [18](docs/adf/18_trigger_schedule.png) |

### Evidence

| When (IST) | What | Result |
|---|---|---|
| 17 Nov 22:59 | First load into the new catalog (14 Nov Bronze batch, full history) | 10,020 orders |
| 17 Nov 23:28 | Simulator day: ADF copied 25 orders (20 new, 5 changed), 47 items, 20 payments, then started the job | 10,040 orders, 23,054 fact rows, gross 39,710,334 |
| 18–25 Nov 00:30 | 8 scheduled runs, started by the trigger, no source changes | 8 of 8 succeeded, 23 of 23 activities each, 0 incremental rows copied (`docs/adf_scheduled_runs.txt`) |

The gross revenue here includes Cancelled orders; the §7.7 figure 32,424,661.00 excludes them.

Before the Azure Databricks build, the same notebooks ran on Databricks Free Edition (13–14 Nov). `docs/nightly_job.jpg`,
`docs/idempotency_proof.jpg`, `docs/adf_run.txt` and `docs/incremental_run.txt` are from that stage.

## Gold data model

Two facts and three shared dimensions. The full ER diagram, with columns, keys and tested relationships, is in
[`docs/er_diagram.md`](docs/er_diagram.md).

```mermaid
erDiagram
    dim_customer ||--o{ fact_sales : "customer_id"
    dim_product  ||--o{ fact_sales : "product_id"
    dim_date     ||--o{ fact_sales : "order_date"
    dim_date     ||--o{ fact_web_sessions : "session_date"
    dim_customer |o..o{ fact_web_sessions : "customer_id (not tested)"
```

- `fact_sales`: one row per order item
- `fact_web_sessions`: one row per website session
- `dim_customer`, `dim_product`, `dim_date`: one row per customer, product and calendar day

## Known limitation

The Bronze folder is named by UTC date and the file name is fixed, so two pipeline runs on the same UTC date write to the same file.
This happened on 17 Nov: the 00:30 IST run (19:00 UTC, still 17 Nov) replaced the 23:28 batch file with an empty one,
because the watermark had already moved. Silver and Gold were not affected (the rows were already merged), but that day's
Bronze history was lost. One scheduled run a day avoids it; the proper fix is to add the run time to the folder or file name.

## Fabric dashboard (M6)

![AtliQ Sales Dashboard](docs/fabric_dashboard.jpg)

- **Workspace** `atliq-capstone` on a Fabric **F2** capacity in `rg-atliq-capstone` (the free Fabric trial was refused
  for this tenant; the capacity is paused when not in use).
- **Data:** `tools/export_gold.py` exports the five Gold tables to Parquet and they are loaded into the Lakehouse `atliq_gold`.
  The screenshot shows the export of 14 Nov, taken before the move to Azure Databricks; it was not refreshed afterwards.
  Gold is now on ADLS, so a OneLake shortcut could replace the export.
- **Model:** Direct Lake semantic model `atliq_sales_model`; relationships and measures are in
  [`fabric/model.tmdl`](fabric/model.tmdl) (applied through the TMDL view): fact_sales to dim_customer, dim_product
  and dim_date; fact_web_sessions to dim_date, so the date slicer also filters the funnel.
- **Revenue definition (stated on the dashboard):** Gross = non-cancelled orders; Returned shown separately;
  Net = Gross − Returned. Gross 32,588,817 = the §7.7 32,424,661 plus exactly the 2026-11-14 ADF batch.
- **Funnel:** 23,193 sessions → 13,309 product views → 7,391 add to cart → 4,442 checkouts → 3,446 purchases,
  conversion 14.9% (matches §7.7).

## Repo layout

| Path | What |
|---|---|
| `sql/` | OLTP schema, seed data, `etl.control_table` + watermark procedure (starter package) |
| `python/daily_order_simulator.py` | Adds new/updated orders to Azure SQL (starter package) |
| `csv/`, `clickstream/` | Supplier price list, marketing spend, web clickstream JSON (starter package) |
| `tools/push_notebooks.py` | Imports the notebooks + dbt project into the workspace |
| `tools/make_job.py` | Creates the nightly job and exports `jobs/nightly_job.json` |
| `tools/azure_up.sh`, `tools/load_oltp.py` | Azure SQL + ADLS setup and OLTP load with count checks |
| `adf/arm_template.json` | The whole ADF factory: linked services, parameterised datasets, `pl_nightly_ingest` (with the Databricks job activity), schedule trigger |
| `tools/adf_up.sh` | Deploy + run the pipeline |
| `tools/dbx_up.sh` | Upload notebooks + dbt project, create/update the job |
| `tools/dbx_backfill.sh` | First load into an empty catalog |
| `tools/sim_orders.sh` | One simulated business day in Azure SQL |
| `tools/run_job.py` | Trigger the nightly job and print `run_audit` |
| `tools/export_gold.py`, `fabric/model.tmdl` | Gold → Parquet for the Fabric Lakehouse; semantic-model relationships + DAX measures |
| `.github/workflows/ci.yml` | dbt CI on every pull request |
| `databricks/01_bronze_to_silver.py` | Cleaning rules, `dq_log`, MERGE into Silver, quiet-night guard |
| `databricks/02_checkpoints.py` | The 28 §7.7 checkpoint queries |
| `databricks/03_run_audit.py` | Appends one row per run to `atliq.silver.run_audit` |
| `atliq_gold/` | dbt project: staging views, Gold star schema, tests |
| `jobs/nightly_job.json` | Exported job definition (user email masked) |
| `docs/` | Write-up, ER diagram, DQ report, run evidence; `docs/adf/` has every pipeline block |
| `tools/seed_to_bronze.py`, `upload.py`, `adf_pull.sh` | Earlier Free Edition build, not used in the Azure flow |

## Run it

Needs [uv](https://docs.astral.sh/uv/). Copy `.env.example` to `.env` and fill in the workspace values.

```bash
uv sync
bash tools/azure_up.sh              # resource group, Azure SQL (Basic), ADLS, budget alert
uv run tools/load_oltp.py           # 7 OLTP scripts + count check
```

One-time setup in the portal (evidence: `docs/external_location_test.jpg`, `docs/cluster_config.png`, `docs/adf/13_…png`):

1. Create the Azure Databricks workspace (Premium) in `rg-atliq-capstone`.
2. Give its access connector **Storage Blob Data Contributor** on the storage account. In Unity Catalog, create the storage
   credential, the external location `abfss://lakehouse@<account>.dfs.core.windows.net/` and the catalog `atliq` (managed location `uc/atliq`).
3. Give the data factory's managed identity **Contributor** on the workspace (after `adf_up.sh` has created the factory).
4. Set the storage account name in `BRONZE` in `databricks/01_bronze_to_silver.py`.

```bash
bash tools/dbx_up.sh                # notebooks + dbt project + nightly job (prints the job id)
# add DBX_WS, DBX_CLUSTER_ID and DBX_JOB_ID to azure.env
bash tools/adf_up.sh                # deploy ADF and run it once: copies, then the Databricks job
az datafactory trigger start -g rg-atliq-capstone --factory-name <factory> -n tr_nightly_0030
bash tools/sim_orders.sh            # optional: new orders for tonight's run
```
The first `adf_up.sh` run fails at `run_dbx_job` until step 3 is done; do step 3, then run `bash tools/adf_up.sh run`.
`python/.env` (Azure SQL) and `.env` (Databricks) are gitignored; copy the `.env.example` files.

## Key results (checkpoints, §7.7)

- Customers 1,000 real in 10 cities; products 60 in 6 categories; orders 9,961 after test-order removal.
- `fact_sales` 22,959 rows. Payments 8,183 totalling 32,424,661.00 = gross revenue of non-cancelled orders.
- Returned 4,574,944 → net 27,849,717.
- Clickstream: 426 bad events quarantined, 23,193 sessions; funnel 13,309 → 7,391 → 4,442 → 3,446.

## Idempotency

Silver uses `MERGE` on business keys and skips a night with no new Bronze batch
(the "quiet night" guard); Gold is rebuilt by dbt. Two consecutive job runs give identical
row counts and revenue (see `docs/idempotency_proof.jpg` and `atliq.silver.run_audit`).

## Data quality

Every cleaning rule logs the rows it touched to `atliq.silver.dq_log`; the full report with the
§7.7 comparison is in [`docs/dq_report.md`](docs/dq_report.md). Unknown text variants become NULL
and fail a dbt test instead of disappearing silently.

## Architecture write-up

[`docs/architecture.md`](docs/architecture.md): why OLTP and OLAP are split, the control table and
watermarks, quiet nights, and idempotency.

## Cost and clean-up

Everything on Azure lives in `rg-atliq-capstone` (SQL Basic ≈ $5/month, ADLS and ADF pennies, Fabric F2 ≈ $0.36/hour only while resumed),
with a ₹1,500 budget alert. Databricks adds a job cluster of about 15 minutes a night. Deleting that one resource group removes it all.

## Secrets

No secrets are committed. `.env` and `python/.env` are gitignored; dbt's `profiles.yml` reads
only `env_var()`; the job export masks the user email.
