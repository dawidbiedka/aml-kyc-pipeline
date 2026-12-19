# AML/KYC Data Pipeline — Architecture

## 1. Project Overview

The **AML/KYC Data Pipeline** is an ETL project designed to demonstrate reliable ingestion, data validation, transformation, and preparation of banking-related data for AML/KYC analysis.

The project uses Apache Airflow to orchestrate data pipelines and PostgreSQL as the data warehouse. The infrastructure runs in Docker Compose.

The architecture separates data processing into distinct layers:

- **RAW** — preserves source data with minimal interpretation.
- **REF** — stores reference data used during transformations.
- **STAGING** — contains validated and standardized projections of raw data.
- **CORE** — planned layer for integrated business entities and transaction data.
- **MARTS** — planned analytical layer.

The main engineering objectives are:

- Efficient ingestion of large CSV datasets.
- Separation of ingestion and transformation responsibilities.
- Transactional consistency and rollback protection.
- Idempotent pipeline execution.
- Explicit data quality rules.
- Rejection tracking and reconciliation.
- Database schema versioning through migrations.
- Preparation of data for downstream AML/KYC analytics.

### Technology Stack

| Component | Technology |
|---|---|
| Workflow orchestration | Apache Airflow 3.3.1 |
| Database | PostgreSQL 16 |
| Containerization | Docker Compose |
| Programming language | Python |
| Data format | CSV |
| Database integration | Airflow PostgresHook |
| Bulk ingestion | PostgreSQL COPY FROM STDIN |
| SQL transformations | PostgreSQL |
| Transformation framework | dbt Core 1.8.9 (reserved for marts) |
| Version control | Git |
| Database migrations | Custom Python migration runner |

---

## 2. System Architecture

The project uses a containerized architecture consisting of Apache Airflow and PostgreSQL.

Airflow executes ingestion and transformation tasks, while PostgreSQL stores the data and performs SQL-based processing.

### High-level architecture

```text
                  +----------------------+
                  |      CSV Sources     |
                  | Accounts / Transactions
                  |       / Patterns     |
                  +----------+-----------+
                             |
                             v
                  +----------------------+
                  |    Apache Airflow    |
                  |   DAG Orchestration  |
                  +----------+-----------+
                             |
                             v
                  +----------------------+
                  |   File Validation    |
                  |   CSV Ingestion      |
                  +----------+-----------+
                             |
                             v
                  +----------------------+
                  |     RAW Layer        |
                  |  Original Source Data|
                  +----------+-----------+
                             |
                             v
                  +----------------------+
                  |   STAGING Layer      |
                  | Validation / Mapping |
                  | Standardization      |
                  +----------+-----------+
                             |
                  +----------+-----------+
                  |                      |
                  v                      v
        +-------------------+  +----------------------+
        | Reference Tables  |  | Rejected Records     |
        | REF               |  | STAGING              |
        +-------------------+  +----------------------+
                             |
                             v
                  +----------------------+
                  |     CORE Layer      |
                  | Integrated Data Model|
                  +----------+-----------+
                             |
                             v
                  +----------------------+
                  |    Analytical       |
                  |    MARTS / AML       |
                  +----------------------+
```

The CORE and MARTS layers represent planned development stages and are not yet implemented.

### Data Flow

1. Source CSV files are made available to Airflow containers through mounted Docker volumes.
2. Airflow validates the input files.
3. Data is ingested into PostgreSQL RAW tables.
4. Raw records are transformed into the STAGING layer.
5. Reference tables are used to enrich selected attributes.
6. Records that cannot satisfy mandatory structural requirements are stored in rejection tables.
7. Data quality checks verify the completeness and consistency of the transformation.
8. Validated data will eventually be integrated into CORE and exposed through analytical MARTS.

---

## 3. Database Architecture

The database is organized into separate schemas to distinguish ingestion, reference data, and transformation responsibilities.

### 3.1 RAW schema

The RAW layer preserves source data with minimal interpretation.

Its purpose is to maintain a reliable representation of the original input and provide a reproducible starting point for downstream transformations.

Raw source columns are stored as TEXT wherever practical. Technical metadata is stored in appropriate database types.

#### Table: `raw.raw_accounts`

The table contains account-related data imported from `HI-Small_accounts.csv`.

| Column | Description |
|---|---|
| raw_id | Unique technical identifier |
| bank_name_raw | Original bank name |
| bank_id_raw | Original bank identifier |
| account_number_raw | Original account number |
| entity_id_raw | Original entity identifier |
| entity_name_raw | Original entity name |
| source_file | Source CSV filename |
| source_row_number | Original source record position |
| batch_id | Identifier of the Airflow DAG Run |
| loaded_at | Timestamp of ingestion |

The RAW layer does not perform business-level interpretation of the source attributes.

For example, `bank_id_raw` remains TEXT in RAW and is converted into BIGINT only during staging, after validation.

### 3.2 REF schema

The REF schema contains reference datasets used during transformations.

#### Table: `ref.bank_country_prefixes`

This table maps bank-name prefixes to country names.

| Column | Description |
|---|---|
| prefix | Bank-name prefix |
| country_name | Corresponding country |

The reference table currently contains 32 prefixes.

During account staging, the pipeline uses a case-insensitive prefix match:

```sql
r.bank_name_raw ILIKE b.prefix || '%'
```

A LEFT JOIN is used so that unmatched bank names do not cause source records to disappear.

If no reference match exists, `bank_country` remains NULL.

### 3.3 STAGING schema

The STAGING layer contains transformed and validated representations of RAW data.

Unlike RAW, STAGING applies:

- Data type conversions.
- Attribute extraction.
- Reference-data enrichment.
- Mandatory-field validation.
- Data quality flags.
- Rejection rules.

The current implementation includes:

- `staging.stg_accounts`
- `staging.stg_rejected_rows`

#### Table: `staging.stg_accounts`

This table stores the standardized account-level records.

| Column | Description |
|---|---|
| raw_id | Reference to the originating raw record |
| account_number | Standardized account number |
| bank_id | Bank identifier converted to BIGINT |
| bank_name | Bank name |
| bank_country | Country resolved through REF |
| entity_id | Entity identifier |
| entity_name | Original entity name |
| entity_type | Entity type extracted from entity_name |
| entity_number | Numeric entity identifier extracted from entity_name |
| source_file | Source CSV filename |
| source_row_number | Original source record position |
| batch_id | Ingestion batch identifier |
| staged_at | Staging timestamp |
| quality_issues | Array of detected data quality issues |

The primary key is:

```sql
PRIMARY KEY (bank_id, account_number)
```

This composite key was selected after profiling the source dataset.

The analysis showed that account numbers are not globally unique, but the pair `(bank_id, account_number)` is unique in the analyzed dataset.

#### Entity attribute extraction

The source `entity_name_raw` contains values such as:

```text
Corporation #29152
Partnership #31313
Sole Proprietorship #53090
```

The staging transformation separates these values into:

- `entity_type`
- `entity_number`

For example:

```text
Corporation #29152
        |
        +-- entity_type = Corporation
        +-- entity_number = 29152
```

#### Data quality flags

The `quality_issues` column is a TEXT array.

The current implementation detects:

- `MISSING_BANK_NAME`
- `MISSING_ENTITY_ID`
- `MISSING_ENTITY_NAME`

Missing descriptive attributes do not automatically cause rejection.

The project follows the principle:

**Do not discard records unnecessarily — preserve them and flag quality issues.**

### 3.4 Rejected records

#### Table: `staging.stg_rejected_rows`

Records that cannot satisfy mandatory structural requirements are stored separately.

| Column | Description |
|---|---|
| rejected_id | Unique rejection identifier |
| source_table | Originating RAW table |
| raw_id | Identifier of the original record |
| reason | Rejection reason |
| raw_payload | Original record serialized as JSON text |
| batch_id | Ingestion batch identifier |
| source_file | Source CSV filename |
| rejected_at | Rejection timestamp |

The current account staging pipeline rejects records with invalid or missing `bank_id` values.

The rejection table preserves the original payload, making it possible to investigate why a record was rejected.

---

## 4. DAG Design

The current account ingestion process is implemented through two separate DAGs:

- `load_raw_accounts`
- `load_stg_accounts`

Both are manually triggered using `schedule=None`.

### 4.1 load_raw_accounts

Responsible for ingesting account data into the RAW layer.

The DAG performs:

1. Source file validation.
2. Retrieval of the Airflow DAG Run context.
3. Assignment of a `batch_id`.
4. Creation of a temporary PostgreSQL staging table.
5. Bulk loading through `COPY FROM STDIN`.
6. Replacement of previously loaded records from the same source file.
7. Insertion into `raw.raw_accounts`.
8. Record count validation.

The temporary table separates CSV ingestion from insertion into the permanent RAW table.

PostgreSQL COPY is used instead of individual INSERT statements to reduce database communication overhead and improve ingestion performance.

### 4.2 load_stg_accounts

Responsible for transforming RAW account records into STAGING.

The DAG uses `PostgresHook` to establish a PostgreSQL connection.

The transformation is performed directly in SQL.

The task executes the following operations:

1. Reads the source filename.
2. Retrieves rejection thresholds from Airflow Variables.
3. Deletes previously staged records associated with the source file.
4. Deletes previously rejected records associated with the source file.
5. Inserts valid records into `staging.stg_accounts`.
6. Converts `bank_id_raw` into BIGINT after validating its format.
7. Resolves `bank_country` through the reference table.
8. Extracts `entity_type` and `entity_number`.
9. Populates the `quality_issues` array.
10. Inserts structurally invalid records into `staging.stg_rejected_rows`.
11. Verifies the RAW-to-STAGING record balance.
12. Checks the rejection threshold.

The transformation uses a single database transaction.

### 4.3 Rejection thresholds

The pipeline uses two configurable Airflow Variables:

| Variable | Current value |
|---|---:|
| `MAX_REJECTION_RATE` | `0.001` |
| `MAX_REJECTION_ROWS` | `50` |

The effective rejection limit is calculated as:

```python
effective_limit = min(
    raw_count * max_rejection_rate,
    max_rejection_rows
)
```

Both the percentage-based and absolute limits must be respected.

The smaller limit is authoritative.

The intended rejection policy has two levels:

- **WARNING** — at least one record is rejected, but the total remains within the configured threshold.
- **FAIL** — the rejection threshold is exceeded, causing the transaction to roll back.

The current implementation enforces the FAIL threshold. Persistent warning and execution-level monitoring are planned for a later stage.

---

## 5. Reliability and Error Handling

### 5.1 Transaction Management

The account staging task performs its database modifications within a single transaction.

The transaction includes:

- Deletion of previous staging records.
- Deletion of previous rejected records.
- Insertion of accepted records.
- Insertion of rejected records.
- Record balance validation.
- Rejection threshold validation.

If an exception occurs, the transaction is rolled back.

Conceptually:

```text
BEGIN TRANSACTION
       |
       v
DELETE previous staging records
       |
       v
DELETE previous rejected records
       |
       v
INSERT accepted records
       |
       v
INSERT rejected records
       |
       v
CHECK RECORD BALANCE
       |
       v
CHECK REJECTION THRESHOLD
       |
       v
    SUCCESS?
     /    \
   YES     NO
    |       |
 COMMIT  ROLLBACK
```

This prevents failed transformations from leaving partially replaced datasets.

### 5.2 Idempotency

Both RAW ingestion and account staging are designed to support repeated execution for the same source file.

Before inserting new records, the pipeline deletes existing records associated with that file.

The same replacement logic is applied to rejected records.

This ensures that repeated executions do not accumulate duplicate records.

Idempotency has been tested by executing the DAGs multiple times and verifying that record counts remain unchanged.

### 5.3 Record reconciliation

The staging pipeline verifies:

```text
RAW = ACCEPTED + REJECTED
```

The check ensures that every source record is accounted for.

If the balance does not match, the task raises an exception and rolls back the transaction.

### 5.4 Concurrent execution protection

The DAGs use:

```python
max_active_runs=1
```

This prevents multiple active runs of the same DAG from executing simultaneously.

It reduces the risk of concurrent runs modifying the same source dataset.

---

## 6. Database Migrations

The database schema is managed through a custom Python migration runner.

Migration files are stored in the repository and executed in version order.

The migration system includes:

- Migration version tracking.
- SHA256 checksums.
- Duplicate version validation.
- Filename validation.
- PostgreSQL advisory locking.
- Transactional migration execution.

Applied migrations are recorded in:

```text
public.schema_migrations
```

Current migrations include:

| Migration | Purpose |
|---|---|
| `001_create_ref_bank_country_prefixes.sql` | Creates the bank-country reference table |
| `002_add_quality_issues_to_stg_accounts.sql` | Adds data quality flags to account staging |
| `003_add_source_file_to_stg_rejected_rows.sql` | Adds source-file tracking to rejected records |

This approach makes database schema changes reproducible and version-controlled.

---

## 7. Data Profiling and Validation

The account dataset was profiled before implementing the staging transformation.

### Source dataset

| Metric | Result |
|---|---:|
| Source file | `HI-Small_accounts.csv` |
| Total records | 518,581 |
| Distinct account numbers | 518,573 |
| Distinct `(bank_id, account_number)` pairs | 518,581 |

The profiling confirmed that account numbers are not globally unique.

The composite key `(bank_id, account_number)` is unique in the analyzed dataset.

### Additional profiling findings

- No NULL or empty account numbers were found.
- No NULL bank identifiers were found.
- No invalid numeric bank identifiers were found.
- No bank identifiers exceeded the BIGINT range.
- No duplicate composite account keys were found.
- Entity names followed the expected type-and-number format in the analyzed dataset.
- Bank-country prefix matching was tested for ambiguous matches.
- No multiple reference matches were found for the distinct bank names analyzed.

The country lookup returned NULL for some bank names without a matching reference prefix. This is currently accepted behavior rather than a rejection condition.

### Data quality policy

The project distinguishes between two types of data problems:

**Structural problems**

These prevent a record from being safely represented in STAGING.

Example:
- Missing or invalid bank identifier.

Such records are rejected and stored in `staging.stg_rejected_rows`.

**Descriptive problems**

These do not prevent the record from being represented.

Examples:
- Missing bank name.
- Missing entity identifier.
- Missing entity name.

Such records are accepted and flagged through `quality_issues`.

---

## 8. Testing and Validation Results

The initial account ingestion and staging implementation was tested using `HI-Small_accounts.csv`.

### RAW ingestion

| Test | Result |
|---|---|
| Source file validation | Implemented |
| Initial ingestion | Passed |
| Record count validation | Passed |
| Batch ID assignment | Passed |
| Repeated execution | Passed |
| No duplicate accumulation | Passed |

### STAGING transformation

| Test | Result |
|---|---|
| Initial transformation | Passed |
| RAW-to-STAGING record balance | Passed |
| Composite primary key | Verified |
| Bank identifier validation | Implemented |
| Entity attribute extraction | Verified |
| Bank-country reference lookup | Verified |
| Data quality flags | Tested |
| Rejected record insertion | Implemented |
| Rejected records replacement | Verified |
| Configurable rejection thresholds | Implemented |
| Idempotent staging rerun | Passed |
| Transaction rollback | Passed |

### Transaction rollback test

A deliberate exception was temporarily introduced after the DELETE operations.

The DAG failed as expected.

The number of previously staged records remained unchanged:

```text
Before failure: 518581
After failure:  518581
```

This confirmed that the transaction rollback protected the existing dataset.

### Final account staging reconciliation

The latest successful execution produced:

| Metric | Result |
|---|---:|
| RAW records | 518,581 |
| ACCEPTED records | 518,581 |
| REJECTED records | 0 |

The reconciliation check passed:

```text
518581 = 518581 + 0
```

The account staging pipeline currently processes the complete source dataset without rejecting any records.

---

## 9. Current Limitations and Future Improvements

The current implementation focuses on reliable account ingestion and staging.

The following capabilities remain planned.

### Pipeline Development

- Implement RAW ingestion for transaction data.
- Implement RAW ingestion for pattern data.
- Profile transaction and pattern datasets.
- Implement corresponding STAGING transformations.
- Introduce CORE data models.

### Data Quality and Monitoring

- Implement persistent WARNING-level reporting for rejected records.
- Add a pipeline execution registry.
- Store rejection thresholds and execution results for auditing.
- Track rejection reasons separately.
- Define and implement duplicate business-key handling.
- Expand data quality rules for additional datasets.

### Data Warehouse Development

- Integrate account and transaction data in CORE.
- Introduce entity relationship models.
- Develop analytical MARTS.
- Use dbt for transformations and tests in the MARTS layer.

### AML/KYC Analytics

Potential future functionality includes:

- Transaction monitoring.
- Suspicious activity detection.
- Entity relationship analysis.
- Graph-based financial network analysis.
- Time-series analysis of transaction behavior.
- Machine learning models for anomaly detection.

---

## 10. Project Status

### Implemented

- Containerized Apache Airflow and PostgreSQL environment.
- RAW account ingestion using PostgreSQL COPY.
- Source file validation.
- Batch identification.
- Transactional RAW loading.
- Idempotent RAW ingestion.
- Custom database migration runner.
- REF bank-country prefix mapping.
- Account STAGING transformation.
- Data type conversion and attribute extraction.
- Data quality flags.
- Rejected record storage.
- Configurable rejection thresholds.
- RAW-to-STAGING reconciliation.
- Transaction rollback verification.
- Idempotent STAGING execution.

### In progress / planned

- Persistent WARNING reporting.
- Pipeline execution registry.
- RAW transaction ingestion.
- RAW pattern ingestion.
- Transaction and pattern profiling.
- Transaction and pattern staging.
- CORE data model.
- AML/KYC business rules.
- Analytical MARTS and dbt transformations.

The next development phase focuses on implementing efficient RAW ingestion for the transaction dataset, which contains several million records and is significantly larger than the account dataset.