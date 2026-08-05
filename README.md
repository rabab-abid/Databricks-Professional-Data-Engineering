# Databricks-Professional-Data-Engineering

The pipeline ingests raw streaming data arriving from external Kafka topics and structures it through a fully secure, automated lakehouse setup:[ Raw Kafka Feeds (JSON) ]
          │
          ▼  (AutoLoader loading data from Multiplexer source)
   ┌─────────────┐
   │   BRONZE    │  --> Raw, unmodified ingestion
   └──────┬──────┘
          │
          ▼  (Structured Streaming / DLT / CDF)
   ┌─────────────┐
   │   SILVER    │  --> Deduplication, Data Quality, SCD Types
   └──────┬──────┘
          │
          ▼  (Stream-Static Joins / Aggregations)
   ┌─────────────┐
   │    GOLD     │  --> Business-ready Materialized Tables & Views
   └─────────────┘
## 🛠️ Key Components & Implementation Details

### 1. Spark Structured Streaming (Core Engineering)
* **AutoLoader Multiplexer:** Configured a unified stream to ingest multiple raw JSON feeds from a landing zone into a single `bronze` table using `cloudFiles`.
* **Streaming Deduplication:** 
* **Slowly Changing Dimensions (SCD):**
  * **SCD Type 0:** Maintained unchanged, historical audit logs for the orders table.
  * **SCD Type 2:** Created full structural tracking versions for books history using effective dates and flags.
  * **SCD Type 1 (CDC Inputs):** Processed Change Data Capture logs to overwrite and update the current state of customer records.
* **Change Data Feed (CDF):** Enabled CDF on the above written customer table to dynamically capture row-level modifications (`INSERT`, `UPDATE`, `DELETE`) for asynchronous downstream consumers.
* **Advanced Joins:** Designed complex Stream-Stream and Stream-Static joins (using stateful watermarking where required) to enrich operational transaction records.

![Checking Orders table after deduplication process](/media/order.png)
*Figure 1: Verifying data consistency by validating matching row counts between the batch view and the active streaming DataFrame after processing micro-batch mergers.*

![Confirming Customers table has unique record after processing CDC input using SCD type 1](/media/cdc.png)
*Figure 2: Running automated data quality unit tests using programmatic `assert` expressions to confirm duplicate elimination on the customers table.*

### 2. Delta Live Tables (DLT)/ Lakeflow Declarative Pipleine (LDP)/Spark Declarative Pipeline (SDP) & Pipeline Orchestration
* **Declarative ELT:** Re-engineered the complete pipeline lifecycle inside the Delta Live Tables framework using a mix of declarative **SQL and Python API components**.
* **Expectations:** Defined inline data quality constraints (`CONSTRAINT ... EXPECT ... ON VIOLATION`) to enforce data rules, capture metrics, and quarantine corrupted tracking events automatically using both SQL & Python.
* **Gold Level Aggregations:** Published auto-updating streaming tables and materialized views inside the Gold catalog to surface real-time KPIs (e.g., country metrics and author trends).

### 3. Workflow Automation (Databricks Jobs)
* **Conditional Workflow Execution:** Built an end-to-end task graph using Databricks Jobs. The workflow uses conditional triggers to evaluate if new raw landing data is present before spinning up the downstream DLT computation engine.
* **For Loops:** Deployed custom programmatic loops inside the job scheduler to cycle through and query validation outputs directly from streaming and materialized table structures.

![Jobs DAG inside Databricks(/media/job.png)
*Figure 3: The complete production execution DAG managed inside Databricks Jobs, demonstrating isolated task dependency chains.*

### 4. Data Governance & PII Security
* **GDPR-Compliant Deletes (Propagating Deletes):** Designed an automated data erasure pipeline to capture hard deletion markers from incoming customer CDC feeds. The architecture tracks a legal 30-day grace period before wiping the user records completely from both the core `customers` tables and `customer-orders` tables using Change Data Feed CDF
* **Delta Vacuuming:** Executed optimized `VACUUM` sequences to purge dead physical files from underlying cloud object storage, ensuring records cannot be exposed via Delta Time Travel or historic Change Data Feed records.
* **Dynamic Views:** Secured access to corporate data using Dynamic Views. Columns containing personally identifiable information (PII) like email addresses, first names, and last names are automatically masked or visible based on the cluster user's workspace entitlements and identity groups.

