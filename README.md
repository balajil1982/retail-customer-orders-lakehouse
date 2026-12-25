# Retail Customer & Orders Lakehouse

**End-to-end data engineering project using Databricks Free Edition, Apache Spark, Delta Lake, Unity Catalog, Lakeflow Jobs, and GitHub.**

> Portfolio project / learning implementation. This repository demonstrates an enterprise-style lakehouse design in Databricks Free Edition. It is not a claim of a production deployment or of enterprise-grade security controls being enabled.

## 1. Project overview

This project implements a retail customer and orders data platform using the Medallion Architecture. Source customer and order CSV files are generated and stored in a Unity Catalog Volume. The data is processed through Bronze, Silver, and Gold layers, then checked through a reusable data-quality framework.

The project demonstrates:

- Source data generation and ingestion.
- Bronze Delta persistence with ingestion metadata.
- Silver standardization, validation, deduplication, and rejected-record handling.
- Gold business aggregations and KPIs.
- Reusable Python engineering utilities, decorators, logging, and retry handling.
- Data-quality rules and Bronze-to-Silver / Gold reconciliation.
- Lakeflow Jobs orchestration.
- Unity Catalog table registration and lineage inspection.
- Git-based project versioning and portfolio documentation.

## 2. Business scenario

A retail business needs trusted customer and order information for customer-level and state-level sales reporting. Source data can contain missing fields, invalid email addresses, inconsistent state casing, duplicate orders, invalid order amounts, and customer references that do not exist in the approved customer dataset.

The pipeline preserves raw input, applies explicit validation rules, separates rejected records, and publishes business-ready aggregates.

## 3. Technology stack

| Area | Technology |
|---|---|
| Platform | Databricks Free Edition |
| Compute | Serverless |
| Processing | Apache Spark / PySpark |
| Storage | Delta Lake |
| Governance and catalog | Unity Catalog |
| Orchestration | Lakeflow Jobs |
| Languages | Python, SQL |
| Version control | Git / GitHub |
| Data architecture | Medallion (Bronze, Silver, Gold) |

## 4. Architecture

```mermaid
flowchart TD
    A["Generated customer and order CSV files"] --> B["Unity Catalog Volume: landing"]
    B --> C["Bronze Delta tables"]
    C --> D["Silver validation and standardization"]
    D --> E["Gold business aggregations"]
    D --> F["Rejected-record tables"]
    E --> G["Business analytics and reporting"]
    D --> H["Data Quality Framework"]
    E --> H
    H --> I["DQ rule results, rejected records, summary"]
```

### Medallion layers

| Layer | Responsibility | Main tables |
|---|---|---|
| Landing | Source CSV files | `landing/customers`, `landing/orders` |
| Bronze | Raw source preservation and ingestion metadata | `bronze_customers`, `bronze_orders` |
| Silver | Standardization, validation, deduplication, referential checks | `silver_customers`, `silver_orders` |
| Rejected | Records failing defined processing rules | `rejected_customers`, `rejected_orders` |
| Gold | Business-ready aggregations | `gold_customer_sales`, `gold_state_sales`, `gold_order_summary` |
| Data quality | Rule-level outcomes and reporting | `dq_rule_results`, `dq_rejected_records`, `dq_summary` |

## 5. Unity Catalog objects

- Catalog: `retail_lakehouse`
- Schema: `customer_orders`
- Volume: `landing`
- Landing path: `/Volumes/retail_lakehouse/customer_orders/landing`

The project verification captured 12 permanent tables in `retail_lakehouse.customer_orders`.

## 6. Notebook implementation

| Notebook | Purpose |
|---|---|
| `01_Project_Setup` | Catalog, schema, and landing-volume setup |
| `02_Source_Data_Generation` | Generate sample customer and order source files |
| `03_Customers_Bronze_Layer` | Ingest raw customer data into Bronze |
| `04_Customers_Silver_Layer` | Standardize and validate customers; separate rejects |
| `05_Orders_Bronze_Layer` | Ingest raw order data into Bronze |
| `06_Orders_Silver_Layer` | Validate, deduplicate, and check customer references |
| `07_Gold_Aggregations` | Customer, state, and overall order KPIs |
| `08_Python_Engineering_Utilities` | Logging, decorators, retry, schema, and quality utilities |
| `09_Data_Quality_Framework` | Rule evaluation, reconciliation, rejected records, and summary |

## 7. Sample data and expected validation outcomes

The sample dataset was designed to include data-quality scenarios rather than only clean records.

### Customers

- 8 source/Bronze records.
- 5 valid Silver customer records.
- 3 rejected customer records: missing email, invalid email, and missing state.

### Orders

- 12 source/Bronze records.
- 6 valid Silver orders.
- 6 rejected order records, including a duplicate order, a negative amount, and orders with customer references not present in the approved Silver customer set.

### Gold business results

Based on the sample records used in the notebooks:

| KPI | Expected value |
|---|---:|
| Approved customers | 5 |
| Active customers | 4 |
| Valid orders | 6 |
| Total revenue | $2,350.00 |
| Average order value | $391.67 |
| Highest order value | $600.00 |
| Lowest order value | $150.00 |

Expected customer-level sales:

| Customer | Orders | Revenue |
|---|---:|---:|
| John Smith | 2 | $400.00 |
| David Miller | 2 | $800.00 |
| Sarah Wilson | 1 | $600.00 |
| Robert Brown | 0 | $0.00 |
| Michael Clark | 1 | $550.00 |

Expected state-level revenue:

| State | Orders | Revenue |
|---|---:|---:|
| Texas | 3 | $1,350.00 |
| California | 1 | $600.00 |
| Virginia | 2 | $400.00 |
| New York | 0 | $0.00 |

## 8. Data quality framework

The framework evaluates customer completeness, uniqueness, email validity, state completeness, order completeness, positive order amount, customer referential integrity, Bronze-to-Silver reconciliation, and Gold KPI consistency.

The implemented quality output tables are:

- `dq_rule_results`
- `dq_rejected_records`
- `dq_summary`

A failed quality rule is a reported data-quality outcome; it is not automatically a notebook execution failure. Reconciliation and output persistence are validated separately.

## 9. Lakeflow Jobs orchestration

The validated workflow is named:

`Retail_Customer_Orders_Lakehouse_Pipeline`

Task dependency design:

```mermaid
flowchart TD
    A["02 Source Data Generation"] --> B["03 Customers Bronze"]
    A --> C["05 Orders Bronze"]
    B --> D["04 Customers Silver"]
    C --> E["06 Orders Silver"]
    D --> F["07 Gold Aggregations"]
    E --> F
    F --> G["09 Data Quality Framework"]
```

The project owner observed a successful run in Databricks Jobs & Pipelines after correcting the missing PySpark functions import in the source-generation notebook.

Notebook 08 is a utility demonstration notebook and is not a required production task in the main data pipeline.

## 10. Unity Catalog governance

Verified in the workspace:

- Catalog `retail_lakehouse` and schema `customer_orders` exist.
- The project schema contains 12 permanent tables.
- Gold table metadata was inspected.
- Unity Catalog lineage for `gold_customer_sales` displayed `silver_orders` and `silver_customers` as upstream tables, with related notebook and job assets.

Permission review:

- `SHOW GRANTS` queries were executed for the catalog, schema, and Gold table.
- Those queries returned no rows in the captured results. This is documented as **no explicit grant rows returned**, not as proof that no one has access.
- Table owner was not conclusively captured in the available evidence and should be verified separately before claiming ownership.

See [architecture/governance.md](architecture/governance.md).

## 11. Repository structure

```text
retail-customer-orders-lakehouse/
├── README.md
├── architecture/
│   ├── solution_architecture.md
│   ├── medallion_architecture.md
│   ├── data_flow.md
│   └── governance.md
├── notebooks/
│   ├── 01_Project_Setup
│   ├── 02_Source_Data_Generation
│   ├── 03_Customers_Bronze_Layer
│   ├── 04_Customers_Silver_Layer
│   ├── 05_Orders_Bronze_Layer
│   ├── 06_Orders_Silver_Layer
│   ├── 07_Gold_Aggregations
│   ├── 08_Python_Engineering_Utilities
│   └── 09_Data_Quality_Framework
├── src/
├── tests/
├── jobs/
├── sql/
└── evidence/
```

The `src/`, `tests/`, `jobs/`, and `sql/` folders are intended locations for reusable modules, automated tests, exported job configuration, and analytics SQL as those artifacts are added. Do not represent placeholder folders as completed implementation.

## 12. How to reproduce

1. Open a Databricks workspace with Unity Catalog and Serverless compute available.
2. Import or clone this repository into a Databricks Git folder.
3. Run notebooks in order from `01_Project_Setup` through `09_Data_Quality_Framework`.
4. Confirm that the catalog, schema, and landing volume are available.
5. Verify the expected Bronze, Silver, rejected, Gold, and DQ tables.
6. Configure the Lakeflow Job using the dependency graph above.
7. Run the job manually and inspect task outputs.
8. Review Unity Catalog table metadata and lineage.
9. Capture current execution screenshots in `evidence/`.

Exact UI options and Free Edition capabilities can change. Confirm available features in the workspace before applying any administrative or security configuration.

## 13. Limitations and future enhancements

This is an enterprise-style learning and portfolio implementation on Databricks Free Edition. It does not claim that production-grade access controls, enterprise identity integration, CI/CD deployment, monitoring, or service-level objectives have been fully implemented.

Potential next enhancements:

- Extract notebook functions into versioned Python modules under `src/`.
- Add automated unit tests and a test execution workflow.
- Parameterize notebooks and jobs for environments.
- Add incremental ingestion and late-arriving data handling.
- Add schema evolution and data-contract enforcement.
- Add richer DQ thresholds, severity routing, and alerting.
- Add dashboarding over Gold and DQ summary tables.
- Add CI checks and deployment automation.

## 14. Evidence

Add genuine screenshots from your own Databricks workspace to `evidence/`. Suggested evidence:

- Bronze and Silver validation outputs.
- Gold aggregation results.
- Data-quality rule results and summary.
- Successful Lakeflow Job run.
- Unity Catalog table listing.
- Unity Catalog lineage graph.

Do not commit access tokens, credentials, secrets, or confidential customer data.

## 15. Author and project status

This repository is a technical portfolio demonstration of Databricks lakehouse engineering, orchestration, data quality, and governance concepts. Update this section with your preferred public profile links and the final verified implementation status before publishing.
