# Retail Databricks Pipeline (Repo 2)

Enterprise Azure Databricks developer pipeline for the **retail** lakehouse domain, deployed via **Databricks Asset Bundles (DABs)** and **GitHub Actions OIDC** onto infrastructure provisioned by Repo 1 (`Databricks_CI_CD_enterprise`).

## Architecture & Guardrails

- **Strict Two-Repo Separation**: Zero Terraform, zero Azure infra code, and zero platform-admin credentials in this repository.
- **Zero-CLI Developer Workflow**: Developers write PySpark + unit tests and open PRs. Only GitHub Actions CI/CD runners install the Databricks CLI and run `databricks bundle validate` / `databricks bundle deploy`.
- **Zero-PAT Authentication (OIDC)**: GitHub Actions authenticates to Azure Databricks via Workload Identity Federation (`ARM_CLIENT_ID`, `ARM_TENANT_ID`, `ARM_USE_OIDC=true`) using least-privilege Service Principals:
  - `dev` environment -> `sp-retail-pipeline-dev`
  - `prod` environment -> `sp-retail-pipeline-prod` (protected by Required Reviewers)
- **FinOps & No-NAT Compliance**:
  - All DABs job tasks run on **Serverless compute** (`environment_key: serverless_default`, `client: "1"`), requiring 0 VNet IPs and no NAT Gateway.
  - Catalog names are never hardcoded (`_dev`/`_prod`) in PySpark code; `--catalog ${var.catalog}` injects `retail_dev` or `retail_prod` at deploy/run time.
- **Decoupled Scheduling**: Jobs are unscheduled by default so external enterprise schedulers (Control-M, Stonebranch, Airflow) or manual `databricks bundle run` triggers can invoke them cleanly via the Databricks Jobs REST API.

## Repository Structure

```text
retail-databricks-pipeline/
├── databricks.yml                      # DABs bundle (dev & prod targets, Serverless job, ${var.catalog})
├── pyproject.toml                      # Packages src/utils as a reusable platform .whl
├── requirements.txt                    # pyspark, chispa, pytest
├── README.md                           # Developer guide, SDK pattern & CI/CD setup
├── src/
│   ├── pipelines/
│   │   ├── bronze_ingest.py            # Sample retail orders -> ${catalog}.bronze.orders_raw
│   │   ├── silver_transform.py         # Cleans, DQ gate & AuditLogger -> ${catalog}.silver.orders (+ quarantine)
│   │   └── gold_aggregate.py           # Daily revenue & customer KPIs -> ${catalog}.gold.daily_sales
│   └── utils/
│       ├── audit.py                    # Reusable AuditLogger -> ${catalog}.gold.pipeline_audit
│       └── dq_checks.py                # Reusable DQRule + evaluate_dq_rules (valid vs quarantine)
├── tests/
│   ├── conftest.py                     # Local SparkSession pytest fixture
│   └── test_silver_transform.py        # pytest + chispa tests for transform, DQ gate, audit & gold
└── .github/
    └── workflows/
        └── deploy.yml                  # PR: pytest + validate | main: deploy dev -> (approval) -> deploy prod
```

## Reusable Platform SDK Pattern (`src/utils/`)

`src/utils/` is structured with `pyproject.toml` (`retail-platform-sdk`) so it can be built (`python -m build`) into a shared `.whl` and distributed across domain repositories via Databricks Serverless environment dependencies or a private PyPI/UC Volume:

- `utils.dq_checks.evaluate_dq_rules(df, rules)` splits any DataFrame into `(valid_df, quarantine_df)` and records `dq_failure_reasons` + `quarantined_at`.
- `utils.audit.AuditLogger` writes standardized run metrics (`run_id`, `job_name`, `layer`, `target_table`, `input_count`, `output_count`, `quarantine_count`, `status`) to `${catalog}.gold.pipeline_audit`.

## Local Shift-Left Testing

```bash
python -m venv .venv
source .venv/bin/activate   # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
pytest -v
```
