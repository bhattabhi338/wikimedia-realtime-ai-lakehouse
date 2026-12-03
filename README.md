# 🛡️ Wikipedia Edit-War & AI Monitoring Lakehouse

A streaming pipeline on Databricks that watches Wikipedia edits in near real time. It flags pages that are being edited back and forth, catches large deletions, and uses an LLM to triage edits based on their size and the editor's comment.

The source is Wikimedia's EventStreams API. Events go through Confluent Cloud (Kafka), land in Delta tables governed by Unity Catalog, and are processed with Structured Streaming.

## How it works

```
Wikimedia SSE  ->  Confluent Kafka  ->  Bronze (raw)  ->  Silver (deduped, byte diffs)
                                                              |
                                              +---------------+----------------+
                                              v                                v
                                  Gold: edit_war_alerts          Gold: ai_moderated_edits
```

**Bronze** keeps the raw events as they come in.

**Silver** removes duplicates using a 10-minute watermark and calculates how many bytes each edit added or removed.

**Gold: edit_war_alerts** counts activity in 5-minute event-time windows. It uses HyperLogLog (`approx_count_distinct`) to estimate how many distinct editors touched a page, so memory stays bounded. It also flags mass deletions, meaning edits that remove 500 bytes or more. Results are written with an idempotent `MERGE` inside `foreachBatch`, so reruns don't create duplicate rows.

**Gold: ai_moderated_edits** sends each edit to Llama 3.3 through `ai_query`, with a structured response format. The model sees the byte change and the editor's comment together and returns a triage label. Calls that fail are logged and skipped (`failOnError => false`) instead of stopping the stream. Bot and canary edits are filtered out before any LLM call to save cost.

Contributor usernames and IP addresses are hidden with a Unity Catalog column mask. Access depends on who is querying.

**Consumption:** an AI/BI dashboard (committed as `.lvdash.json`) and a Genie space for natural-language questions. Both respect Unity Catalog permissions.

## Design choices

- **Limiting how much data each batch reads.** `maxOffsetsPerTrigger = 1000` and `maxFilesPerTrigger = 5` keep a backlog from overwhelming a batch. Jobs run with `Trigger.AvailableNow()` on serverless compute, so they process what's new and stop.
- **Memory stays bounded.** The 10-minute watermark and `dropDuplicatesWithinWatermark` on `meta_id` keep state from growing forever. HyperLogLog sketches use a fixed amount of memory per window.
- **Secrets stay out of the code.** Kafka credentials are stored in a Databricks secret scope.
- **Two layers of masking.** Column masks check both `session_user()` and `is_account_group_member()`.
- **Deployment comes from Git.** Lakeflow Jobs pull directly from `main`, so the deployed code matches the repo.

## Running it

[Prerequisites: Databricks workspace with Unity Catalog and serverless compute, a Confluent Cloud cluster, and a Llama 3.3 endpoint available to `ai_query`.]

1. [Create the secret scope and store the Kafka credentials.]
2. [Set the catalog and schema names.]
3. [Run the Bronze ingestion job, then the Silver and Gold jobs, or deploy the Lakeflow Jobs from the repo.]
4. [Import the dashboard from `.lvdash.json`.]
