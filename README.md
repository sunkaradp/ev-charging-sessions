# EV Charging Sessions

[![Python CI](https://github.com/sunkaradp/ev-charging-sessions/actions/workflows/python-ci.yml/badge.svg?branch=main)](https://github.com/sunkaradp/ev-charging-sessions/actions/workflows/python-ci.yml)

A collaborative Python data-pipeline project for synthetic electric-vehicle charging-session data. The repository contains a local Kafka producer/consumer path and an Airflow batch workflow. It is an engineering project, not a deployed production analytics service.
A collaborative Python data-pipeline project for synthetic electric-vehicle charging-session data. The repository contains a local Kafka producer/consumer path and an Airflow batch workflow. It is an engineering project, not a deployed production analytics service.

## Implemented pipeline

```mermaid
flowchart LR
  G[Synthetic event generator] --> P[Kafka producer]
  P --> K[(Kafka topic)]
  K --> C[Streaming consumer]
  C --> W[Rolling 60-second window]
  W --> S[Console summaries and rule-based alerts]

  F[CSV / JSON / JSONL input] --> A[Airflow batch DAG]
  A --> N[Normalize and validate]
  N --> T[Aggregate by date, city and station]
  T --> O[Daily aggregate CSV]
```

### Current implementation

- Generates synthetic charging-session events.
- Validates producer configuration and uses acknowledged Kafka publishing with retries and idempotence.
- Persists acknowledged events to a local JSONL file.
- Consumes events and reports rolling-window summaries with simple threshold alerts.
- Runs a batch workflow that reads local files, normalizes fields, validates records and writes daily aggregates.
- Includes Python CI checks and unit tests for producer behavior and batch transformations.

The repository also discusses Google Pub/Sub, BigQuery, BigQuery ML and dashboards as possible cloud extensions. They are not represented here as verified deployed integrations or production capabilities.

## My contribution

This is a team project. The commit and pull-request history is the source of truth for individual attribution.

My documented changes include:

- Improving Kafka producer configuration validation, acknowledgements, retry behavior, event identifiers and UTC timestamps.
- Extracting and testing reusable batch transformation functions.
- Adding Python CI coverage for the producer and batch transformations.
- Improving repository hygiene by excluding generated local Airflow artifacts.

I do not claim sole authorship of the complete platform or of components outside those changes.

## Run the automated checks

Use Python 3.11 or a compatible environment with the test dependencies installed:

```bash
pip install -r requirements-test.txt
PYTHONPATH=. pytest -q
python -m compileall -q batch_airflow data_gen tests
```

The current test suite contains eight test functions across the Kafka producer and batch transformation modules.

## Verification and limitations

The current automated checks cover producer configuration and event generation, plus batch transformation behavior. They do not establish end-to-end Kafka throughput, production latency, cloud deployment reliability or machine-learning forecast accuracy.

Before making performance claims, the project needs reproducible integration runs with recorded input/output counts, broker and consumer measurements, and retained evaluation artifacts.

- [Architecture and implemented components](docs/architecture.md)
- [CI checks, test inventory and evidence gaps](docs/evidence.md)

## Contribution

Changes should include focused tests where practical. Please open an issue before proposing a larger feature so its scope and implementation status can be agreed.
