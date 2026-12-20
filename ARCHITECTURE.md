AML/KYC Data Pipeline — Architecture
1. Project Overview
The AML/KYC Data Pipeline is a data engineering project designed to demonstrate reliable ingestion, data validation, transformation, and preparation of banking-related data for AML/KYC analysis.

The project uses Apache Airflow for workflow orchestration and PostgreSQL as the data warehouse. dbt is reserved for the analytical MARTS layer. The infrastructure runs in Docker Compose.

The architecture separates data processing into distinct layers:
- RAW — preserves source data with minimal interpretation.
- REF — stores reference data used during transformations.
- STAGING — contains standardized source-level data and data quality results.
- CORE — planned layer for integrated business entities and transaction data. Its implementation approach remains undecided.
- MARTS — planned analytical layer, with dbt reserved for its transformations.
The main engineering objectives are:
- Efficient ingestion of large CSV datasets.
- Separation of ingestion and transformation responsibilities.
- Transactional consistency and rollback protection.
- Idempotent pipeline execution.
- Explicit and testable data quality rules.
- Rejection tracking and record reconciliation.
- Database schema versioning through migrations.
- Preparation of data for downstream AML/KYC analytics.
Technology Stack
Component	Technology
Workflow orchestration	Apache Airflow 3.3.1
Database	PostgreSQL 16
Containerization	Docker Compose
Programming language	Python
Data formats	CSV, TXT
Database integration	Airflow PostgresHook
Bulk ingestion	PostgreSQL COPY FROM STDIN for CSV; Python line-by-line loading for patterns
SQL transformations	PostgreSQL
Transformation framework	dbt Core 1.8.9 (reserved for MARTS)
dbt adapter	dbt-postgres 1.8.2
Version control	Git
Database migrations	Custom Python migration runner
2. System Architecture
The project uses a containerized architecture consisting of Apache Airflow and PostgreSQL.

The responsibilities are separated as follows:
- Airflow orchestrates workflows and controls execution order.
- Python handles source file validation and ingestion.
- PostgreSQL stores data and executes SQL transformations.
- dbt is reserved for transformations and data quality testing in the MARTS layer.
High-level architecture
                  +----------------------+
                  |      Source Files     |
                  | Accounts / Transactions
                  | Patterns (TXT)      |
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
                  |   Python Ingestion   |
                  | File Validation      |
                  | COPY / Line-by-line  |
                  +----------+-----------+
                             |
                             v
                  +----------------------+
                  |      RAW Layer       |
                  | Original Source Data|
                  +----------+-----------+
                             |
                             v
                  +----------------------+
                  |   STAGING Layer      |
                  | Airflow / SQL         |
                  | Validation / Mapping |
                  +----------+-----------+
                             |
                             v
                  +----------------------+
                  |     CORE Layer       |
                  | Integrated Data Model|
                  +----------+-----------+
                             |
                             v
                  +----------------------+
                  |         dbt          |
                  | MARTS Transformations|
                  | Data Quality Tests   |
                  +----------+-----------+
                             |
                             v
                  +----------------------+
                  |    Analytical        |
                  |    MARTS / AML       |
                  +----------------------+

        +-------------------+
        | Reference Tables  |
        | REF               |
        +-------------------+

        +-------------------+
        | Rejected Records  |
        | STAGING           |
        +-------------------+
CORE and MARTS represent planned development stages and are not yet implemented.

The account STAGING transformation is implemented in an Airflow DAG using SQL. Its transactional guarantees are an intentional part of the current architecture.

The implementation approach for CORE will be decided separately.
Data Flow
1. Source CSV files are made available to Airflow containers through mounted Docker volumes.
2. Airflow validates the input files.
3. Python ingests source records into PostgreSQL RAW tables.
4. Airflow executes SQL transformations that populate the STAGING layer.
5. Reference tables are used to enrich selected attributes.
6. Structurally invalid records are stored in rejection tables.
7. Data quality checks verify the completeness and consistency of transformations.
8. Validated data will eventually be integrated into CORE.
9. dbt will be used for transformations and data quality tests in MARTS.
3. Database Architecture
The database is organized into separate schemas to distinguish ingestion, reference data, and transformation responsibilities.
3.1 RAW schema
The RAW layer preserves source data with minimal interpretation.

Its purpose is to maintain a reliable representation of the original input and provide a starting point for downstream transformations.

Raw source columns are stored as TEXT wherever practical. Technical metadata is stored in appropriate database types.
Table: raw.raw_accounts
The table contains account-related data imported from HI-Small_accounts.csv.
Table: raw.raw_transactions
The table contains source transaction records imported from HI-Small_Trans.csv. Source transaction attributes are preserved as TEXT in RAW. Technical metadata includes raw_id, source_file, source_row_number, batch_id, and loaded_at.

The file contains 5,078,345 data records. The loader uses chunked PostgreSQL COPY FROM STDIN and validates the loaded record count against the source file.
Table: raw.raw_patterns
The table contains the original lines imported from HI-Small_patterns.txt.
Column	Description
raw_id	Unique technical identifier
line_number	Original line number in the source file
line_text	Original line content without the line terminator
source_file	Source filename
batch_id	Identifier of the Airflow DAG Run
loaded_at	Timestamp of ingestion
The loader preserves every source line, including blank lines and BEGIN / END markers. It does not parse pattern definitions or transaction records at the RAW stage.

The file contains 4,318 lines. The loader reads the file line by line in Python and inserts records through a temporary PostgreSQL table before transferring them to the permanent RAW table.
Column	Description
raw_id	Unique technical identifier
bank_name_raw	Original bank name
bank_id_raw	Original bank identifier
account_number_raw	Original account number
entity_id_raw	Original entity identifier
entity_name_raw	Original entity name
source_file	Source CSV filename
source_row_number	Original source record position
batch_id	Identifier of the Airflow DAG Run
loaded_at	Timestamp of ingestion
The RAW layer does not perform business-level interpretation of source attributes.

For example, bank_id_raw remains TEXT in RAW and is converted into BIGINT only after validation in the downstream transformation.
3.2 REF schema
The REF schema contains reference datasets used during transformations.
Table: ref.bank_country_prefixes
This table maps bank-name prefixes to country names.
Column	Description
prefix	Bank-name prefix
country_name	Corresponding country
The reference table currently contains 32 prefixes.

During account staging, the transformation uses a case-insensitive prefix match:
r.bank_name_raw ILIKE b.prefix || '%'
A LEFT JOIN is used so that unmatched bank names do not cause source records to disappear.

If no reference match exists, bank_country remains NULL. This is currently accepted behavior and does not cause rejection.
3.3 STAGING schema
The STAGING layer contains standardized representations of RAW data.

Its responsibilities include:
- Data type conversions.
- Attribute extraction.
- Reference-data enrichment.
- Mandatory-field validation.
- Data quality flags.
- Rejection classification.
The current implementation includes:
- staging.stg_accounts
- staging.stg_rejected_rows
Account staging is implemented in the load_stg_accounts Airflow DAG. The SQL transformation is executed within a database transaction to preserve consistency between accepted and rejected records.
Table: staging.stg_accounts
This table stores standardized account-level records.
Column	Description
raw_id	Reference to the originating raw record
account_number	Standardized account number
bank_id	Bank identifier converted to BIGINT
bank_name	Bank name
bank_country	Country resolved through REF
entity_id	Entity identifier
entity_name	Original entity name
entity_type	Entity type extracted from entity_name
entity_number	Numeric entity identifier extracted from entity_name
source_file	Source CSV filename
source_row_number	Original source record position
batch_id	Ingestion batch identifier
staged_at	Staging timestamp
quality_issues	Array of detected data quality issues
The primary key is:
PRIMARY KEY (bank_id, account_number)
This composite key was selected after profiling the source dataset.

Account numbers are not globally unique, but the pair (bank_id, account_number) was unique across the analyzed dataset.
Entity attribute extraction
The source entity_name_raw contains values such as:
Corporation #29152
Partnership #31313
Sole Proprietorship #53090
The transformation separates these values into:
- entity_type
- entity_number
For example:
Corporation #29152
        |
        +-- entity_type = Corporation
        +-- entity_number = 29152
Data quality flags
The quality_issues column is a TEXT array.

The current implementation detects:
- MISSING_BANK_NAME
- MISSING_ENTITY_ID
- MISSING_ENTITY_NAME
Missing descriptive attributes do not automatically cause rejection.

The project follows the principle:

Do not discard records unnecessarily — preserve them and flag quality issues.
3.4 Rejected records
Table: staging.stg_rejected_rows
Records that cannot satisfy mandatory structural requirements are stored separately.
Column	Description
rejected_id	Unique rejection identifier
source_table	Originating RAW table
raw_id	Identifier of the original record
reason	Rejection reason
raw_payload	Original record serialized as JSON text
batch_id	Ingestion batch identifier
source_file	Source CSV filename
rejected_at	Rejection timestamp
The account staging implementation currently recognizes these rejection reasons:
Reason	Description
INVALID_BANK_ID	Missing or non-numeric bank identifier
BANK_ID_OUT_OF_RANGE	Numeric bank identifier exceeds the BIGINT range
MISSING_ACCOUNT_NUMBER	Missing or empty account number
DUPLICATE_BUSINESS_KEY	Record belongs to a duplicated (bank_id, account_number) group
All records belonging to a duplicated valid business key are rejected, rather than arbitrarily selecting one record.

The rejection table preserves the original payload, making it possible to investigate why a record was rejected.
4. DAG Design
The current ingestion and account staging processes are implemented through the following DAGs:
- load_raw_accounts
- load_raw_transactions
- load_raw_patterns
- load_stg_accounts
The three RAW ingestion DAGs and the account STAGING DAG use schedule=None and are manually triggered.
4.1 load_raw_accounts
Responsible for ingesting account data into the RAW layer.

The DAG performs:
1. Source file validation.
2. Retrieval of the Airflow DAG Run context.
3. Assignment of a batch_id.
4. Creation of a temporary PostgreSQL table.
5. Bulk loading through COPY FROM STDIN.
6. Replacement of previously loaded records from the same source file.
7. Insertion into raw.raw_accounts.
8. Record count validation.
The temporary table separates CSV ingestion from insertion into the permanent RAW table.

PostgreSQL COPY is used instead of individual INSERT statements to reduce database communication overhead and improve ingestion performance.
4.2 load_raw_transactions
Responsible for ingesting transaction data into raw.raw_transactions.

The DAG performs:
1. Source file validation.
2. Retrieval of the Airflow DAG Run context and assignment of a batch_id.
3. Creation of a temporary PostgreSQL table.
4. Chunked ingestion using PostgreSQL COPY FROM STDIN.
5. Replacement of previously loaded records from the same source file.
6. Insertion into raw.raw_transactions.
7. Validation that the source file count matches the loaded batch count.
The source file HI-Small_Trans.csv contains 5,078,345 data records. The successful load was reconciled with 5,078,345 total rows, 5,078,345 distinct source row numbers, source row numbers from 1 to 5,078,345, and one batch.
4.3 load_raw_patterns
Responsible for ingesting the pattern source file into raw.raw_patterns.

The DAG performs:
1. Source file existence and non-empty validation.
2. Retrieval of the Airflow DAG Run context and assignment of a batch_id.
3. Creation of a temporary PostgreSQL table.
4. Reading the TXT file line by line in Python.
5. Assignment and preservation of the original line number, including blank lines.
6. Replacement of previously loaded records from the same source file.
7. Transfer from the temporary table into raw.raw_patterns using INSERT ... SELECT.
8. Transaction commit or rollback.
The source file HI-Small_patterns.txt contains 4,318 lines. The successful load was validated with 4,318 total rows, 4,318 distinct line numbers, line numbers from 1 to 4,318, and one batch.
4.4 load_stg_accounts
Responsible for transforming RAW account records into STAGING.

The DAG uses PostgresHook to establish a PostgreSQL connection.

The transformation is performed directly in SQL.

The task executes the following operations:
1. Reads the source filename from an Airflow Variable.
2. Retrieves rejection thresholds from Airflow Variables.
3. Deletes previously staged records associated with the source file.
4. Deletes previously rejected records associated with the source file.
5. Inserts valid records into staging.stg_accounts.
6. Validates and converts bank_id_raw into BIGINT.
7. Resolves bank_country through the reference table.
8. Extracts entity_type and entity_number.
9. Populates the quality_issues array.
10. Inserts structurally invalid records into staging.stg_rejected_rows.
11. Verifies the RAW-to-STAGING record balance.
12. Rejects empty source datasets.
13. Checks the rejection threshold.
The transformation uses a single database transaction.
4.3 Rejection thresholds
The pipeline uses configurable Airflow Variables:
Variable	Production value
MAX_REJECTION_RATE	0.001
MAX_REJECTION_ROWS	50
STG_ACCOUNTS_SOURCE_FILE	HI-Small_accounts.csv
The effective rejection limit is calculated as:
effective_limit = min(
    raw_count * max_rejection_rate,
    max_rejection_rows
)
The smaller of the percentage-based and absolute limits is authoritative.

The rejection policy has two levels:
- WARNING — at least one record is rejected, but the total remains within the configured threshold.
- FAIL — the rejection threshold is exceeded, causing the transaction to roll back.
The current implementation enforces the FAIL threshold. Persistent warning reporting and execution-level monitoring are planned for a later stage.
5. Reliability and Error Handling
5.1 Transaction Management
The account staging task performs its database modifications within a single transaction.

The transaction includes:
- Deletion of previous staging records.
- Deletion of previous rejected records.
- Insertion of accepted records.
- Insertion of rejected records.
- Record balance validation.
- Empty-source validation.
- Rejection threshold validation.
If an exception occurs, the transaction is rolled back.

This prevents failed transformations from leaving partially replaced datasets.

The atomic transaction also ensures that accepted records and their corresponding rejection records are committed together.
5.2 Idempotency
All three RAW ingestion DAGs and account staging are designed to support repeated execution for the same source file.

Before inserting new records, the pipeline deletes existing records associated with that file.

The same replacement logic is applied to rejected records.

This ensures that repeated executions do not accumulate duplicate records.

Idempotency has been tested by executing the DAGs multiple times and verifying that record counts remain unchanged.
5.3 Record Reconciliation
The staging pipeline verifies:
RAW = ACCEPTED + REJECTED
The check ensures that every source record is accounted for.

If the balance does not match, the task raises an exception and rolls back the transaction.
5.4 Empty Source Protection
A source file that produces no RAW records must not result in a successful staging execution.

The pipeline explicitly checks the number of RAW records associated with the selected source file.

If the count is zero, the task raises an exception and the transaction is rolled back.

This prevents an empty input or incorrect source selection from silently replacing a previously populated staging dataset with an empty result.
5.5 Concurrent Execution Protection
The DAGs use:
max_active_runs=1
This prevents multiple active runs of the same DAG from executing simultaneously.

It reduces the risk of concurrent runs modifying the same source dataset.
6. Database Migrations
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
public.schema_migrations
Current migrations include:
Migration	Purpose
001_create_ref_bank_country_prefixes.sql	Creates the bank-country reference table
002_add_quality_issues_to_stg_accounts.sql	Adds data quality flags to account staging
003_add_source_file_to_stg_rejected_rows.sql	Adds source-file tracking to rejected records
This approach makes applied schema changes version-controlled and allows the migration runner to detect changes to previously applied migration files.

The current migration set does not yet represent a complete bootstrap definition for every database object. Full database reconstruction from an empty PostgreSQL instance remains future work.
7. Data Profiling and Validation
The account dataset was profiled before implementing the staging transformation.
Source dataset
Metric	Result
Source file	HI-Small_accounts.csv
Total records	518,581
Distinct account numbers	518,573
Distinct (bank_id, account_number) pairs	518,581
The profiling confirmed that account numbers are not globally unique.

The composite key (bank_id, account_number) is unique in the analyzed dataset.
Additional profiling findings
- No NULL or empty account numbers were found.
- No NULL or non-numeric bank identifiers were found.
- No bank identifiers exceeded the BIGINT range.
- No duplicate composite account keys were found.
- Entity names followed the expected type-and-number format in the analyzed dataset.
- Bank-country prefix matching was tested for ambiguous matches.
- No multiple reference matches were found for the distinct bank names analyzed.
- bank_country remained NULL for 215,438 records because no matching reference prefix was available.
Unmatched country mappings are currently accepted rather than treated as structural errors.

The staging transformation uses case-insensitive prefix matching to avoid missing matches caused by differences in letter case.
Data Quality Policy
The project distinguishes between two types of data problems.

Structural problems

These prevent a record from being safely represented in STAGING.

Examples:
- Missing or invalid bank identifier.
- Bank identifier outside the BIGINT range.
- Missing or empty account number.
- Duplicate business key.
Such records are rejected and stored in staging.stg_rejected_rows.

Descriptive problems

These do not prevent the record from being represented.

Examples:
- Missing bank name.
- Missing entity identifier.
- Missing entity name.
Such records are accepted and flagged through quality_issues.
8. Testing and Validation Results
The account ingestion and staging implementation was tested using the production source dataset and controlled synthetic test records.
RAW ingestion
Dataset	Source records	Ingestion method	Validation result
Accounts	518,581	PostgreSQL COPY FROM STDIN	Passed
Transactions	5,078,345	Chunked PostgreSQL COPY FROM STDIN	Passed
Patterns	4,318 lines	Python line-by-line + temporary table + INSERT SELECT	Passed
The transaction load was reconciled with 5,078,345 total rows, 5,078,345 distinct source row numbers, source row numbers from 1 to 5,078,345, and one batch.

The pattern load was reconciled with 4,318 total rows, 4,318 distinct line numbers, line numbers from 1 to 4,318, and one batch.

Source file validation, batch ID assignment, and transactional replacement are implemented in the RAW loaders.
STAGING transformation
Test	Result
Initial transformation	Passed
RAW-to-STAGING record balance	Passed
Composite primary key	Verified
Invalid bank identifier rejection	Passed
BIGINT overflow handling	Passed
Empty account number rejection	Passed
Duplicate business key rejection	Passed
Entity attribute extraction	Verified
Bank-country reference lookup	Verified
Data quality flags	Tested
Rejected record payload preservation	Verified
Configurable rejection thresholds	Passed
Empty RAW source protection	Passed
Idempotent staging rerun	Passed
Transaction rollback	Passed
Controlled rejection tests
Synthetic records were used to test conditions not present in the production dataset.

The tests covered:
- Non-numeric and empty bank identifiers.
- Bank identifiers exceeding the BIGINT range.
- Empty and whitespace-only account numbers.
- Duplicate (bank_id, account_number) groups.
- Rejection threshold violations.
- Empty source datasets.
The tests confirmed that structurally invalid records are classified with the expected rejection reason and that original record payloads are preserved.
Transaction rollback test
A deliberate failure was triggered after the DELETE operations.

The DAG failed as expected, and previously staged records remained unchanged.
Before failure: 518581
After failure:  518581
A separate rejection-threshold test confirmed that exceeding the configured limit also causes the transaction to roll back.
Final Account Staging Reconciliation
The successful processing of HI-Small_accounts.csv produced:
Metric	Result
RAW records	518,581
ACCEPTED records	518,581
REJECTED records	0
The reconciliation check passed:
518581 = 518581 + 0
The production dataset contained no records requiring structural rejection.

All synthetic test records were subsequently removed. A final check confirmed that no TEST_% records remained in the RAW, STAGING, or rejected-record tables.
9. Current Limitations and Future Improvements
The current implementation includes reliable RAW ingestion for accounts, transactions, and patterns, together with account STAGING transformation and validation.
9.1 Transformation Architecture
The current architecture separates responsibilities as follows:
- Airflow — ingestion orchestration, execution dependencies, and pipeline control.
- Python — source file handling, validation, and bulk ingestion.
- PostgreSQL / SQL — STAGING transformations and transactional data quality handling.
- dbt — reserved for MARTS transformations and data quality tests.
Account STAGING remains implemented in Airflow/SQL. Its transactional guarantees include rollback when the rejection threshold is exceeded, atomic persistence of accepted and rejected records, and protection against empty RAW input.

The implementation approach for CORE remains an open architectural decision.
9.2 Pipeline Development
The remaining development stages are:
1. Profile transaction and pattern datasets.
2. Implement STAGING transformations for transaction and pattern data.
3. Design and implement the CORE data model.
4. Develop AML/KYC business rules.
5. Evaluate the implemented AML rules and their results.
6. Develop analytical MARTS using dbt.
9.3 Data Quality and Monitoring
- Implement persistent WARNING-level reporting for rejected records.
- Add a pipeline execution registry.
- Store rejection thresholds and execution results for auditing.
- Track rejection reasons and counts separately.
- Expand data quality rules for additional datasets.
9.4 AML/KYC Analytics
Potential future functionality includes:
- Transaction monitoring.
- Suspicious activity detection.
- Entity relationship analysis.
- Graph-based financial network analysis.
- Time-series analysis of transaction behavior.
- Machine learning models for anomaly detection.
10. Project Status
Implemented
- Containerized Apache Airflow and PostgreSQL environment.
- RAW account ingestion using PostgreSQL COPY.
- RAW transaction ingestion using chunked PostgreSQL COPY FROM STDIN.
- RAW pattern ingestion using Python line-by-line reading and a temporary PostgreSQL table.
- Source file validation.
- Batch identification.
- Transactional RAW loading.
- Idempotent RAW ingestion.
- Custom database migration runner.
- REF bank-country prefix mapping.
- Account STAGING transformation in Airflow/SQL.
- Data type conversion and attribute extraction.
- Data quality flags.
- Rejected record storage and reason classification.
- Configurable rejection thresholds.
- RAW-to-STAGING reconciliation.
- Empty-source protection.
- Transaction rollback verification.
- Idempotent STAGING execution.
- Controlled tests for invalid identifiers, BIGINT overflow, missing account numbers, duplicate keys, and rejection thresholds.
Development Roadmap
Stage	Scope	Status
1	RAW and STAGING account ingestion and validation	Completed
2	RAW transaction ingestion	Completed
3	RAW pattern ingestion	Completed
4	Transaction and pattern profiling	Next
5	STAGING transformations for transactions and patterns	Planned
6	CORE data model	Planned
7	AML/KYC business rules	Planned
8	Evaluation of AML rules and results	Planned
9	Analytical MARTS using dbt	Planned
The long-term objective is a modular, reproducible AML/KYC data warehouse in which ingestion, transformation, orchestration, and analytical responsibilities are clearly separated.
11. Architectural Decisions
The following decisions define the current project architecture:
1. STAGING remains in Airflow/SQL. The account staging implementation uses a single database transaction to guarantee rollback when rejection thresholds are exceeded, atomic persistence of accepted and rejected records, and protection against empty RAW input.
2. dbt is reserved for MARTS. It will be used for analytical transformations and data quality tests in the MARTS layer.
3. CORE implementation remains undecided. Its architecture and implementation technology will be selected in a later development stage.
4. Ingestion and transformation remain separate responsibilities. RAW ingestion is handled by Python and PostgreSQL. CSV datasets use PostgreSQL COPY FROM STDIN, while the line-oriented patterns TXT file is read line by line in Python. Downstream SQL transformations are orchestrated through Airflow.
5. Architecture changes require an explicit decision. The development roadmap and established architectural decisions should not be changed implicitly during implementation.# AML/KYC Data Pipeline — Architecture

## 1. Project Overview

The AML/KYC Data Pipeline is a data engineering project that demonstrates reliable ingestion, validation, transformation and preparation of banking-related data for AML/KYC analysis.

Apache Airflow orchestrates the workflows and PostgreSQL acts as the data warehouse. dbt is reserved for the analytical MARTS layer. The whole environment runs in Docker Compose.

The data is processed in distinct layers:

| Layer | Purpose | Status |
|---|---|---|
| RAW | Preserves source data with minimal interpretation | Implemented (accounts, transactions, patterns) |
| REF | Reference data used during transformations | Implemented (bank-country prefixes) |
| STAGING | Standardized source-level data and data quality results | Implemented for accounts; planned for transactions and patterns |
| CORE | Integrated business entities and transaction data | Planned; implementation approach undecided |
| MARTS | Analytical layer built with dbt | Planned |

Main engineering objectives:

- Efficient ingestion of large CSV datasets.
- Separation of ingestion and transformation responsibilities.
- Transactional consistency and rollback protection.
- Idempotent pipeline execution.
- Explicit and testable data quality rules.
- Rejection tracking and record reconciliation.
- Database schema versioning through migrations.
- Preparation of data for downstream AML/KYC analytics.

### Technology Stack

| Component | Technology |
|---|---|
| Workflow orchestration | Apache Airflow 3.3.1 |
| Database | PostgreSQL 16 |
| Containerization | Docker Compose |
| Programming language | Python |
| Data formats | CSV, TXT |
| Database integration | Airflow `PostgresHook` |
| Bulk ingestion | PostgreSQL `COPY FROM STDIN` for CSV; Python line-by-line loading for patterns |
| SQL transformations | PostgreSQL |
| Transformation framework | dbt Core 1.8.9 (reserved for MARTS) |
| dbt adapter | dbt-postgres 1.8.2 |
| Database migrations | Custom Python migration runner |
| Version control | Git |
| CI | GitHub Actions (planned, see section 10) |

## 2. System Architecture

The project uses a containerized architecture consisting of Apache Airflow and PostgreSQL. Responsibilities are separated as follows:

- **Airflow** orchestrates workflows and controls execution order.
- **Python** handles source file validation and ingestion.
- **PostgreSQL** stores data and executes SQL transformations.
- **dbt** is reserved for transformations and data quality tests in the MARTS layer.

### High-level architecture

```mermaid
flowchart TD
    SRC["Source files<br/>Accounts / Transactions (CSV)<br/>Patterns (TXT)"] --> AF["Apache Airflow<br/>DAG orchestration"]
    AF --> PY["Python ingestion<br/>file validation, COPY / line-by-line"]
    PY --> RAW["RAW<br/>original source data"]
    RAW --> STG["STAGING (Airflow / SQL)<br/>validation, mapping, quality flags"]
    REF["REF<br/>reference tables"] --> STG
    STG --> REJ["STAGING<br/>rejected records"]
    STG --> CORE["CORE (planned)<br/>integrated data model"]
    CORE --> DBT["dbt (planned)<br/>MARTS transformations and tests"]
    DBT --> MARTS["Analytical MARTS / AML"]
```

CORE and MARTS are planned stages and are not implemented yet. Account STAGING is implemented as an Airflow DAG using SQL, and its transactional guarantees are an intentional part of the current architecture. The implementation approach for CORE will be decided separately.

### Data flow

1. Source files are made available to Airflow containers through mounted Docker volumes.
2. Airflow validates the input files.
3. Python ingests source records into PostgreSQL RAW tables.
4. Airflow executes SQL transformations that populate the STAGING layer.
5. Reference tables enrich selected attributes.
6. Structurally invalid records are stored in rejection tables.
7. Data quality checks verify completeness and consistency of transformations.
8. Validated data will be integrated into CORE.
9. dbt will be used for transformations and data quality tests in MARTS.

## 3. Database Architecture

The database is organized into separate schemas for ingestion, reference data and transformation results.

### 3.1 RAW schema

RAW preserves source data with minimal interpretation. Its purpose is to keep a reliable representation of the original input as a starting point for downstream transformations. Source columns are stored as `TEXT`; technical metadata uses appropriate database types. RAW performs no business-level interpretation. For example, `bank_id_raw` remains `TEXT` in RAW and is converted to `BIGINT` only after validation in STAGING.

#### `raw.raw_accounts`

Account data imported from `HI-Small_accounts.csv`.

| Column | Type | Description |
|---|---|---|
| `raw_id` | BIGINT | Unique technical identifier |
| `bank_name_raw` | TEXT | Original bank name |
| `bank_id_raw` | TEXT | Original bank identifier |
| `account_number_raw` | TEXT | Original account number |
| `entity_id_raw` | TEXT | Original entity identifier |
| `entity_name_raw` | TEXT | Original entity name |
| `source_file` | TEXT | Source CSV filename |
| `source_row_number` | BIGINT | Original source record position |
| `batch_id` | TEXT | Identifier of the Airflow DAG run |
| `loaded_at` | TIMESTAMPTZ | Timestamp of ingestion |

#### `raw.raw_transactions`

Transaction records imported from `HI-Small_Trans.csv`. The source file has 11 columns, and two of them are both named `Account`. The column mapping is therefore positional: column 3 is the sender account and column 5 is the receiver account. All source attributes are stored as `TEXT`, and type conversion and validation are deferred to STAGING.

| # | Source column | Database column | Type |
|---|---|---|---|
| 1 | Timestamp | `timestamp_raw` | TEXT |
| 2 | From Bank | `from_bank_raw` | TEXT |
| 3 | Account (sender) | `from_account_raw` | TEXT |
| 4 | To Bank | `to_bank_raw` | TEXT |
| 5 | Account (receiver) | `to_account_raw` | TEXT |
| 6 | Amount Received | `amount_received_raw` | TEXT |
| 7 | Receiving Currency | `receiving_currency_raw` | TEXT |
| 8 | Amount Paid | `amount_paid_raw` | TEXT |
| 9 | Payment Currency | `payment_currency_raw` | TEXT |
| 10 | Payment Format | `payment_format_raw` | TEXT |
| 11 | Is Laundering | `is_laundering_raw` | TEXT |

Technical metadata:

| Column | Type | Description |
|---|---|---|
| `raw_id` | BIGINT | Primary key, generated from a sequence |
| `source_file` | TEXT | Source CSV filename |
| `source_row_number` | BIGINT | Original source record position |
| `batch_id` | TEXT | Identifier of the Airflow DAG run |
| `loaded_at` | TIMESTAMPTZ | Ingestion timestamp, default `now()` |

The loader uses chunked PostgreSQL `COPY FROM STDIN` and validates the loaded record count against the source file.

#### `raw.raw_patterns`

Original lines imported from `HI-Small_patterns.txt`.

| Column | Type | Description |
|---|---|---|
| `raw_id` | BIGINT | Unique technical identifier |
| `line_number` | BIGINT | Original line number in the source file |
| `line_text` | TEXT | Original line content without the line terminator |
| `source_file` | TEXT | Source filename |
| `batch_id` | TEXT | Identifier of the Airflow DAG run |
| `loaded_at` | TIMESTAMPTZ | Timestamp of ingestion |

The loader preserves every source line, including blank lines and `BEGIN` / `END` markers. It reads the file line by line in Python and inserts the lines through a temporary PostgreSQL table before transferring them to the permanent RAW table. Pattern definitions and transaction records are not parsed at the RAW stage.

### 3.2 REF schema

The REF schema contains reference datasets used during transformations.

#### `ref.bank_country_prefixes`

Maps bank-name prefixes to country names.

| Column | Description |
|---|---|
| `prefix` | Bank-name prefix |
| `country_name` | Corresponding country |

The table currently contains 32 prefixes. Account staging uses a case-insensitive prefix match:

```sql
r.bank_name_raw ILIKE b.prefix || '%'
```

A `LEFT JOIN` is used, so unmatched bank names never cause source records to disappear. If no reference match exists, `bank_country` remains `NULL`. This is currently accepted behavior and does not cause rejection.

### 3.3 STAGING schema

STAGING contains standardized representations of RAW data. Its responsibilities are data type conversion, attribute extraction, reference-data enrichment, mandatory-field validation, data quality flags and rejection classification.

Implemented objects:

- `staging.stg_accounts`
- `staging.stg_rejected_rows`

Account staging is implemented in the `load_stg_accounts` Airflow DAG. The SQL transformation runs in a single database transaction to keep accepted and rejected records consistent.

#### `staging.stg_accounts`

| Column | Description |
|---|---|
| `raw_id` | Reference to the originating raw record |
| `account_number` | Standardized account number |
| `bank_id` | Bank identifier converted to `BIGINT` |
| `bank_name` | Bank name |
| `bank_country` | Country resolved through REF |
| `entity_id` | Entity identifier |
| `entity_name` | Original entity name |
| `entity_type` | Entity type extracted from `entity_name` |
| `entity_number` | Numeric entity identifier extracted from `entity_name` |
| `source_file` | Source CSV filename |
| `source_row_number` | Original source record position |
| `batch_id` | Ingestion batch identifier |
| `staged_at` | Staging timestamp |
| `quality_issues` | `TEXT[]` of detected data quality issues |

Primary key: `PRIMARY KEY (bank_id, account_number)`. The composite key was chosen after profiling: account numbers are not globally unique, but the pair `(bank_id, account_number)` was unique across the analyzed dataset.

**Entity attribute extraction.** Source values such as `Corporation #29152`, `Partnership #31313` or `Sole Proprietorship #53090` are split into `entity_type` (e.g. `Corporation`) and `entity_number` (e.g. `29152`).

**Data quality flags.** The `quality_issues` array currently contains:

- `MISSING_BANK_NAME`
- `MISSING_ENTITY_ID`
- `MISSING_ENTITY_NAME`

Missing descriptive attributes do not cause rejection. The project follows the principle: *do not discard records unnecessarily; preserve them and flag quality issues.*

### 3.4 Rejected records

#### `staging.stg_rejected_rows`

Records that cannot satisfy mandatory structural requirements are stored separately.

| Column | Description |
|---|---|
| `rejected_id` | Unique rejection identifier |
| `source_table` | Originating RAW table |
| `raw_id` | Identifier of the original record |
| `reason` | Rejection reason |
| `raw_payload` | Original record serialized as JSON text |
| `batch_id` | Ingestion batch identifier |
| `source_file` | Source CSV filename |
| `rejected_at` | Rejection timestamp |

Rejection reasons recognized by account staging:

| Reason | Description |
|---|---|
| `INVALID_BANK_ID` | Missing or non-numeric bank identifier |
| `BANK_ID_OUT_OF_RANGE` | Numeric bank identifier exceeds the `BIGINT` range |
| `MISSING_ACCOUNT_NUMBER` | Missing or empty account number |
| `DUPLICATE_BUSINESS_KEY` | Record belongs to a duplicated `(bank_id, account_number)` group |

All records of a duplicated valid business key are rejected, rather than arbitrarily keeping one. Because the original payload is preserved, every rejection can be investigated afterwards.

## 4. DAG Design

Current DAGs:

- `load_raw_accounts`
- `load_raw_transactions`
- `load_raw_patterns`
- `load_stg_accounts`

All four use `schedule=None` and are triggered manually, and all use `max_active_runs=1`.

### 4.1 `load_raw_accounts`

1. Source file validation.
2. Retrieval of the DAG run context and assignment of a `batch_id`.
3. Creation of a temporary PostgreSQL table.
4. Bulk loading through `COPY FROM STDIN`.
5. Replacement of previously loaded records from the same source file.
6. Insertion into `raw.raw_accounts`.
7. Record count validation.

The temporary table separates CSV ingestion from insertion into the permanent RAW table. `COPY` is used instead of individual `INSERT` statements to reduce communication overhead and improve ingestion performance.

### 4.2 `load_raw_transactions`

1. Source file validation.
2. Retrieval of the DAG run context and assignment of a `batch_id`.
3. Creation of a temporary PostgreSQL table.
4. Chunked ingestion using `COPY FROM STDIN`.
5. Replacement of previously loaded records from the same source file.
6. Insertion into `raw.raw_transactions`.
7. Validation that the source file count matches the loaded batch count.

### 4.3 `load_raw_patterns`

1. Source file existence and non-empty validation.
2. Retrieval of the DAG run context and assignment of a `batch_id`.
3. Creation of a temporary PostgreSQL table.
4. Reading the TXT file line by line in Python.
5. Assignment and preservation of the original line number, including blank lines.
6. Replacement of previously loaded records from the same source file.
7. Transfer from the temporary table into `raw.raw_patterns` with `INSERT ... SELECT`.
8. Transaction commit or rollback.

### 4.4 `load_stg_accounts`

Transforms RAW account records into STAGING. The DAG uses `PostgresHook` and performs the transformation directly in SQL, in a single database transaction:

1. Reads the source filename from an Airflow Variable.
2. Retrieves rejection thresholds from Airflow Variables.
3. Deletes previously staged records for the source file.
4. Deletes previously rejected records for the source file.
5. Inserts valid records into `staging.stg_accounts`, validating and converting `bank_id_raw` to `BIGINT`.
6. Resolves `bank_country` through the reference table.
7. Extracts `entity_type` and `entity_number`.
8. Populates the `quality_issues` array.
9. Inserts structurally invalid records into `staging.stg_rejected_rows`.
10. Verifies the RAW-to-STAGING record balance.
11. Rejects empty source datasets.
12. Checks the rejection threshold.

### 4.5 Rejection thresholds

Configurable Airflow Variables:

| Variable | Production value |
|---|---|
| `MAX_REJECTION_RATE` | `0.001` |
| `MAX_REJECTION_ROWS` | `50` |
| `STG_ACCOUNTS_SOURCE_FILE` | `HI-Small_accounts.csv` |

```text
effective_limit = min(raw_count * max_rejection_rate, max_rejection_rows)
```

The smaller of the percentage-based and absolute limits is authoritative. The policy has two levels:

- **WARNING:** at least one record is rejected, but the total stays within the threshold.
- **FAIL:** the threshold is exceeded and the transaction is rolled back.

Only the FAIL level is currently enforced. Persistent warning reporting is planned (see section 9).

## 5. Reliability and Error Handling

### 5.1 Transaction management

Account staging performs all its database modifications in one transaction: deletion of previous staging and rejected records, insertion of accepted and rejected records, balance validation, empty-source validation and threshold validation. If an exception occurs, the transaction is rolled back, so a failed run never leaves a partially replaced dataset. Accepted records and their rejection records are always committed together.

### 5.2 Idempotency

The three RAW DAGs and account staging support repeated execution for the same source file. Existing records for that file are deleted before new ones are inserted, and the same replacement logic applies to rejected records. Idempotency was tested by running the DAGs repeatedly and verifying that record counts stay unchanged.

### 5.3 Record reconciliation

Staging verifies `RAW = ACCEPTED + REJECTED`, so every source record is accounted for. If the balance does not match, the task raises an exception and the transaction is rolled back.

### 5.4 Empty source protection

A source file that produces no RAW records must not lead to a successful staging run. The pipeline checks the number of RAW records for the selected source file, and a count of zero raises an exception and rolls the transaction back. This prevents an empty input or a wrong source selection from silently replacing a populated staging dataset with an empty one.

### 5.5 Concurrent execution protection

`max_active_runs=1` prevents multiple active runs of the same DAG from modifying the same source dataset at the same time.

## 6. Database Migrations

The schema is managed through a custom Python migration runner. Migration files are stored in the repository and executed in version order. The runner provides:

- Migration version tracking.
- SHA-256 checksums (changes to already applied files are detected).
- Duplicate version validation.
- Filename validation.
- PostgreSQL advisory locking.
- Transactional migration execution.

Applied migrations are recorded in `public.schema_migrations`.

| Migration | Purpose |
|---|---|
| `001_create_ref_bank_country_prefixes.sql` | Creates the bank-country reference table |
| `002_add_quality_issues_to_stg_accounts.sql` | Adds data quality flags to account staging |
| `003_add_source_file_to_stg_rejected_rows.sql` | Adds source-file tracking to rejected records |

The current migration set is not yet a complete bootstrap definition of every database object, so rebuilding the database from an empty PostgreSQL instance is future work.

## 7. Data Profiling and Data Quality Policy

### 7.1 Account dataset profiling

The account dataset was profiled before implementing its staging transformation.

| Metric | Result |
|---|---|
| Source file | `HI-Small_accounts.csv` |
| Total records | 518,581 |
| Distinct account numbers | 518,573 |
| Distinct `(bank_id, account_number)` pairs | 518,581 |

Findings:

- Account numbers are not globally unique; `(bank_id, account_number)` is unique in the analyzed dataset.
- No NULL or empty account numbers, no NULL or non-numeric bank identifiers, and no bank identifiers outside the `BIGINT` range.
- Entity names follow the expected type-and-number format.
- No ambiguous bank-country prefix matches were found among the distinct bank names.
- `bank_country` remains `NULL` for 215,438 records because no reference prefix matches. This is accepted rather than treated as a structural error.

Transactions and patterns have not been profiled yet; this is the next roadmap stage.

### 7.2 Data quality policy

The project distinguishes two kinds of data problems.

**Structural problems** prevent a record from being safely represented in STAGING (missing or invalid bank identifier, identifier out of `BIGINT` range, missing or empty account number, duplicate business key). Such records are rejected and stored in `staging.stg_rejected_rows`.

**Descriptive problems** do not prevent representation (missing bank name, entity identifier or entity name). Such records are accepted and flagged through `quality_issues`.

## 8. Testing and Validation Results

Account ingestion and staging were tested with the production source dataset and with controlled synthetic records.

### 8.1 RAW ingestion

| Dataset | Source records | Ingestion method | Result |
|---|---|---|---|
| Accounts | 518,581 | `COPY FROM STDIN` | Passed |
| Transactions | 5,078,345 | Chunked `COPY FROM STDIN` | Passed |
| Patterns | 4,318 lines | Python line-by-line, temporary table, `INSERT ... SELECT` | Passed |

Reconciliation for transactions: 5,078,345 total rows, 5,078,345 distinct source row numbers, row numbers from 1 to 5,078,345, one batch. Reconciliation for patterns: 4,318 total rows, 4,318 distinct line numbers, line numbers from 1 to 4,318, one batch.

### 8.2 Account STAGING

| Test | Result |
|---|---|
| Initial transformation | Passed |
| RAW-to-STAGING record balance | Passed |
| Composite primary key | Verified |
| Invalid bank identifier rejection | Passed |
| `BIGINT` overflow handling | Passed |
| Empty account number rejection | Passed |
| Duplicate business key rejection | Passed |
| Entity attribute extraction | Verified |
| Bank-country reference lookup | Verified |
| Data quality flags | Tested |
| Rejected record payload preservation | Verified |
| Configurable rejection thresholds | Passed |
| Empty RAW source protection | Passed |
| Idempotent staging rerun | Passed |
| Transaction rollback | Passed |

**Controlled rejection tests.** Synthetic records covered conditions absent from the production data: non-numeric and empty bank identifiers, identifiers beyond the `BIGINT` range, empty and whitespace-only account numbers, duplicate `(bank_id, account_number)` groups, threshold violations and empty source datasets. Structurally invalid records were classified with the expected reason and their payloads were preserved.

**Rollback test.** A deliberate failure after the `DELETE` operations made the DAG fail as expected, and the staged records stayed unchanged (518,581 before and after). A separate threshold test confirmed that exceeding the limit also rolls the transaction back.

**Final reconciliation.** Processing `HI-Small_accounts.csv` produced 518,581 RAW, 518,581 accepted and 0 rejected records (`518581 = 518581 + 0`). All synthetic test records were removed afterwards, and a final check confirmed that no `TEST_%` records remain in RAW, STAGING or the rejected-record table.

## 9. Known Limitations and Future Improvements

### 9.1 Known limitations

- **Indexes on RAW.** `raw.raw_transactions` has only the primary key on `raw_id`. Replacing records by `source_file` and filtering by `batch_id` scan the whole table (about 5 million rows). An index can be added in a future migration if staging performance requires it.
- **Metadata constraints.** `source_file`, `source_row_number` and `batch_id` are nullable in RAW. Their consistency is guaranteed by the loaders and verified by reconciliation checks, not by the schema.
- **Migrations.** The migration set does not yet bootstrap the full database from scratch (see section 6).
- **Warnings.** WARNING-level rejection reporting is not persisted yet.
- **Reference data.** `bank_country` is `NULL` for a large share of accounts because the prefix table covers only 32 prefixes.

### 9.2 Data quality and monitoring

- Persistent WARNING-level reporting for rejected records.
- Pipeline execution registry.
- Stored rejection thresholds and execution results for auditing.
- Separate tracking of rejection reasons and counts.
- Additional data quality rules for transactions and patterns.

### 9.3 AML/KYC analytics

Potential future functionality: transaction monitoring, suspicious activity detection, entity relationship analysis, graph-based financial network analysis, time-series analysis of transaction behavior and machine learning models for anomaly detection.

## 10. Project Status and Roadmap

The development stages and their status are tracked in the table below; this table is the single source of truth.

| Stage | Scope | Status |
|---|---|---|
| 1 | RAW and STAGING account ingestion and validation | Completed |
| 2 | RAW transaction ingestion | Completed |
| 3 | RAW pattern ingestion | Completed |
| 4 | Transaction and pattern profiling | Next |
| 5 | STAGING transformations for transactions and patterns | Planned |
| 6 | CORE data model | Planned |
| 7 | AML/KYC business rules | Planned |
| 8 | Evaluation of AML rules and results | Planned |
| 9 | Analytical MARTS using dbt | Planned |
| CI | GitHub Actions: tests, migration check, DAG import check, `dbt parse` | Planned, can run in parallel with stages 4–9 |

## 11. Architectural Decisions

1. **STAGING remains in Airflow/SQL.** The account staging implementation uses a single database transaction to guarantee rollback when rejection thresholds are exceeded, atomic persistence of accepted and rejected records, and protection against empty RAW input.
2. **dbt is reserved for MARTS.** It is used for analytical transformations and data quality tests in the MARTS layer.
3. **The CORE implementation is undecided.** Its architecture and implementation technology will be selected in a later stage.
4. **Ingestion and transformation are separate responsibilities.** RAW ingestion is handled by Python and PostgreSQL: CSV datasets use `COPY FROM STDIN`, and the line-oriented patterns file is read line by line in Python. Downstream SQL transformations are orchestrated through Airflow.
5. **Architecture changes require an explicit decision.** The roadmap and established decisions are not changed implicitly during implementation.