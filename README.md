# br-flights-pipeline

[![ci](https://github.com/JoseEnriq/br-flights-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/JoseEnriq/br-flights-pipeline/actions/workflows/ci.yml)

**English** | [Português](README.pt-BR.md)

A daily pipeline on AWS for every scheduled flight in Brazil, from ANAC's open data. It notices when ANAC publishes or quietly republishes a month, keeps every version it has seen, rebuilds only what changed and checks its own numbers against the delay percentages ANAC publishes.

## The problem

ANAC releases one flight file per month, about four weeks after the month ends, and regenerates recent files every day, sometimes changing flights, usually not. Old months change too: January 2019 was regenerated in May 2026. A project that loads a folder of files once never sees any of this. The files also have traps: a metadata line before the header, two months exported with every date replaced by the text `Microsoft.SqlServer.Dts.Pipeline.BlobColumn`, and delay percentages that count each codeshare flight number as a separate flight.

## How it works

![Architecture: Airflow runs the ingest and dbt on a local machine; data lives in S3 and is queried with Athena](docs/architecture.png)

dbt turns the raw CSV into Parquet staging, incremental by month, and then into the flight fact, the airline, airport and date dimensions, punctuality metrics and the reconciliation with ANAC. A day without news ends after the downloads, with no Athena query. When a file changes, its partition is registered and dbt rebuilds the layers above it. The runbook is [docs/operations.md](docs/operations.md) (in Portuguese).

![Airflow grid with 25 daily runs: one failed, and dbt ran on three days](docs/airflow-runs.png)

Daily runs from November 8 to December 2, 2026. On the 14th, ANAC's site was down through all three tries: the alert e-mail went out, and the next run needed no intervention. dbt ran only on the three days with new files, the first with October's flights.

## Key decisions

All of them, with the alternatives I rejected, are in [docs/decisions.md](docs/decisions.md) (in Portuguese).

- **Change is detected by content, not by date.** The SHA-256 skips the `Atualizado em` line ANAC rewrites daily and ignores row order, so only a real change stores a new version.
- **dbt on Athena instead of Spark.** About 12 MB of CSV a month does not justify a cluster, and Athena charges by bytes read.
- **Broken months stay in raw and out of the model**, listed by hand in `dbt_project.yml`, so a new error of the same kind fails loudly instead of being filtered away.
- **One flight per row.** When a flight number operates twice around the same date, ANAC pairs every scheduled time with every actual one; each flight keeps the actual time closest to its schedule.
- **A least-privilege IAM user runs the pipeline**; no AWS credential is stored in GitHub.

## What the data shows

From the queries in [athena/queries/](athena/queries/) and the models in [dbt/](dbt/):

- **The pandemic:** 6,227 flights operated in April 2020, against 75,574 in April 2019 (−92%). April traffic only passed its 2019 level in 2024, with 77,554.
- **The model matches ANAC:** in the 24 months where ANAC's own percentages are a reliable reference, 95.0% to 99.7% of the airline, flight number and route combinations match its published counts and rates.
- **ANAC's percentages count codeshares:** August 2026 lists 208,412 scheduled legs for 85,713 scheduled flights. Adding up ANAC's percentages to count flights counts the same aircraft several times.
- **Parquet pays off:** 1.08 GB of raw CSV since 2019 became 92 MB of staged Parquet.
- **It costs cents:** US$ 0.31 of AWS usage from the start of the project to November 8, 2026, the history since 2019 included.

## What I left out

Streaming, since ANAC publishes files, not events; Spark and a data warehouse, which this volume does not need. Old raw versions cannot be rebuilt by anyone: ANAC only serves the current file, so they exist only in this project's bucket.

## Reproduce it

Requires Python 3.12, Terraform 1.10+, an AWS account and, for the daily run, Docker. Copy `.env.example` to `.env` and fill it in. A new account has no bucket for the Terraform state yet: [infra/README.md](infra/README.md) has the first run.

```bash
pip install -r requirements-dev.txt
python -m pytest                                          # no AWS account needed
cd infra && terraform init && terraform apply && cd ..    # first run: infra/README.md
python pipeline/create_raw_tables.py
python pipeline/ingest.py --since 2019-01 && python pipeline/ingest_punctuality.py --since 2019-01 && python pipeline/ingest_stats.py
cd dbt && dotenv -f ../.env run -- dbt build && cd ..
cd airflow && docker compose up -d --build                # Airflow on http://localhost:8080
```

Airflow also needs an access key for the pipeline user, in an AWS profile named `br-flights-pipeline`; it is created in the console, outside Terraform. The first `dbt build` over the whole history reads more than the workgroup's 1 GB cutoff; [docs/decisions.md](docs/decisions.md) shows the batched load. Data: [ANAC open data](https://sistemas.anac.gov.br/dadosabertos/), not redistributed here.
