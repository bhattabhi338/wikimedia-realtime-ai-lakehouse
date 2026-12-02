# 🛡️ Real-Time Wikipedia Edit-War & AI Content Integrity Lakehouse

An end-to-end streaming Data + AI Engineering platform built on **Databricks**, **Confluent Cloud (Apache Kafka)**, **Delta Lake (Unity Catalog)**, and **Llama 3.3 (`ai_query`)** processing live global edits from Wikimedia's EventStreams API.

## 🏗️ Architecture
`Wikimedia Live SSE` ➔ `Confluent Cloud Kafka` ➔ `Bronze (Raw Delta)` ➔ `Silver (Watermarked Dedup + Byte Diffs)` ➔ `Parallel Gold`:
- **Gold 1 (`edit_war_alerts`):** Stateful 5-minute Event-Time tumbling windows using HyperLogLog (`approx_count_distinct`) and idempotent `foreachBatch` `MERGE` to detect live edit wars & mass deletions (`<= -500` bytes).
- **Gold 2 (`ai_moderated_edits`):** Structured in-stream LLM triage (`ai_query` + `responseFormat` + `failOnError => false`) fusing numeric `bytes_delta` with free-text editor comments, governed by a dynamic **Unity Catalog Column Mask** redacting contributor usernames/IPs.
- **Consumption:** Version-controlled **AI/BI Dashboard (`.lvdash.json`)** + **Genie** natural-language analytics enforcing viewer-level Unity Catalog permissions.

## ⚙️ Key Engineering Highlights
- **Bounded Stateful Memory:** 10-minute Event-Time watermarks paired with `dropDuplicatesWithinWatermark` on `meta_id` and constant-memory HyperLogLog sketches (`approx_count_distinct`).
- **Backlog & Cost Guardrails:** Source admission controls (`maxOffsetsPerTrigger = 1000`, `maxFilesPerTrigger = 5`), bot/canary pre-filtering prior to LLM calls, and `Trigger.AvailableNow()` incremental micro-batching on Serverless compute.
- **Zero-Trust Security & CI/CD:** Encrypted Kafka credentials via **Databricks Secret Scopes**, dual RBAC/ABAC masking (`session_user()` + `is_account_group_member()`), and **Git-backed Lakeflow Jobs** pulling directly from `main`.
