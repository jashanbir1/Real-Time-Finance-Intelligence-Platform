# Real-Time Financial Intelligence Platform

A real-time streaming data platform that ingests live stock market data the moment trades happen, processes and analyzes it as it flows through a medallion lakehouse on Databricks, loads it into Snowflake as the central source of truth, transforms it into analytical marts with dbt, and makes it accessible through four intelligent interfaces — a Tableau visual dashboard, a conversational LangChain NL-SQL agent, a Pinecone-powered semantic search layer, and an MCP server that gives you direct access to your live pipeline data through Claude Desktop.

Built using Claude Code as the primary AI-assisted development workflow, with Claude API embedded as two distinct live pipeline components.

---

## Table of Contents

- [What We're Solving](#what-were-solving)
- [Architecture Overview](#architecture-overview)
- [Complete Stack](#complete-stack)
- [Project Structure](#project-structure)
- [The Complete Data Flow](#the-complete-data-flow)
- [Delta Lake Medallion Layers](#delta-lake-medallion-layers)
- [Snowflake Schema](#snowflake-schema)
- [dbt Analytical Marts](#dbt-analytical-marts)
- [Transformations](#transformations)
- [Data Quality](#data-quality)
- [Orchestration](#orchestration)
- [Infrastructure as Code](#infrastructure-as-code)
- [DevOps & CI/CD](#devops--cicd)
- [AI Components](#ai-components)
- [LangChain NL-SQL Agent](#langchain-nl-sql-agent)
- [RAG & Vector Layer](#rag--vector-layer)
- [MCP Server](#mcp-server)
- [Tableau Dashboard](#tableau-dashboard)
- [Build Timeline](#build-timeline)
- [Setup & Installation](#setup--installation)
- [Running the Platform](#running-the-platform)
- [Testing](#testing)
- [AI-Driven Development](#ai-driven-development)
- [Phase 2 — Vector Database Extension](#phase-2--vector-database-extension)
- [RAG Design Decisions](#rag-design-decisions)
- [Resume Bullets](#resume-bullets)

---

## What We're Solving

Traditional market data tools give you two things: raw price feeds you have to analyze yourself, or pre-built dashboards that only show what someone else decided was important. Neither is intelligent.

This platform solves three specific gaps:

**The analysis gap.** Raw tick data — thousands of individual trades per minute — is meaningless without context. You need to know not just what the price is, but whether it's behaving unusually relative to its own recent history. The platform computes this automatically in real time — VWAP, volatility, and statistical anomaly detection running continuously on every symbol every minute.

**The accessibility gap.** Even with computed metrics, a business analyst still needs to know SQL and know the schema to ask questions. The LangChain NL-SQL agent eliminates this — anyone types a plain English question and gets back an answer with analyst-grade reasoning, no SQL knowledge required. The MCP server goes further — you as the builder can ask Claude Desktop questions about your live pipeline data directly, without switching tools.

**The explanation gap.** When something unusual happens in the market, you get a flag but no explanation. The Claude anomaly narrator reads the statistical context and writes a plain English explanation of what happened and what it likely means — automatically, every minute, written back into the warehouse where Tableau surfaces it as a live text card.

---

## Architecture Overview

```
Alpaca WebSocket API
        │
        ▼
Apache Kafka (local Docker)
topic: market-ticks · partitioned by symbol
dead letter: market-ticks-failed
        │
        ▼
Spark Structured Streaming (local Docker)
+ Spark SQL transforms
VWAP · volatility · z-score · anomaly detection
        │
        ▼
Databricks — Delta Lake Medallion Lakehouse
  ├── Bronze:  raw_ticks
  ├── Silver:  vwap_windows
  └── Gold:    market_summary
        │
        ▼ Databricks Workflows (60s sink)
Snowflake — Central Source of Truth
  ├── MARKET_SUMMARY       ← gold layer
  ├── VWAP_WINDOWS         ← silver history
  └── DATA_QUALITY_LOG     ← quality metrics
        │
        ▼ dbt runs after sink
Snowflake — Analytical Marts
  ├── mart_daily_performance
  ├── mart_weekly_anomaly_trends
  ├── mart_symbol_correlations
  └── mart_data_quality_scorecard
        │
   ┌────┼────────────┬──────────────┐
   ▼    ▼            ▼              ▼
Tableau  LangChain   Embedding     MCP Server
         NL-SQL      Pipeline      (you + Claude
         Agent       → Pinecone    Desktop)
         (Streamlit)

Claude API: anomaly narrator + NL-SQL reasoning engine
Terraform: all cloud infra as code
GitHub Actions: CI · cluster open/close cron
Claude Code: scaffold · debug · test loop
```

---

## Complete Stack

| Layer | Tool | Purpose | Cost |
|---|---|---|---|
| Data source | Alpaca WebSocket API | Live stock trade events | Free |
| Message queue | Apache Kafka + Zookeeper | Durable event streaming | Free (Docker) |
| Stream processor | Spark Structured Streaming | Real-time windowed aggregations | Free (Docker) |
| Transformations | Spark SQL | VWAP, volatility, anomaly detection | Free |
| Lakehouse | Databricks + Delta Lake | Medallion architecture, ACID transactions | Free (Community Edition) |
| Orchestration | Databricks Workflows | Job scheduling, retries, cluster lifecycle | Free (built into Databricks) |
| Data quality | Great Expectations | Quality checks at every layer | Free |
| Warehouse transforms | dbt | Analytical mart models in Snowflake | Free |
| Data warehouse | Snowflake | Central source of truth, serving layer | ~$1/day active (free trial) |
| IaC | Terraform | All cloud resources provisioned as code | Free |
| CI/CD | GitHub Actions | Tests on push, cluster automation | Free |
| Visual dashboard | Tableau Desktop | Live charts, anomaly feed, narration card | Free (student) |
| Agent framework | LangChain | ReAct NL-SQL agent loop and tool orchestration | Free |
| AI reasoning | Claude API | Anomaly narration + NL-SQL reasoning engine | ~$5 total |
| Agent interface | Streamlit | Conversational chat UI | Free |
| Vector database | Pinecone | Semantic search over anomaly narrations | Free tier |
| AI context protocol | MCP Server | Exposes pipeline data to Claude Desktop | Free |
| Containerization | Docker + Docker Compose | Local Kafka, Spark, Streamlit | Free forever |
| Dev workflow | Claude Code | AI-assisted scaffolding, debugging, testing | Free |

---

## Project Structure

```
market-pulse/
│
├── docker-compose.yml
├── requirements.txt
├── .env                                    # Never committed
├── .gitignore
├── README.md
│
├── terraform/
│   ├── databricks.tf                       # Cluster, workflows, Delta Lake paths
│   ├── snowflake.tf                        # DB, schema, tables, warehouse, roles
│   └── variables.tf
│
├── .github/
│   └── workflows/
│       ├── ci.yml                          # Tests + lint + terraform validate on push
│       ├── market_open.yml                 # Start Databricks cluster 9:20am ET weekdays
│       └── market_close.yml                # Shut down cluster 4:05pm ET weekdays
│
├── producer/
│   └── alpaca_producer.py                  # WebSocket, Kafka publisher, reconnect, dead letter
│
├── streaming/
│   ├── stream_processor.py                 # Spark session, Kafka reader, Delta Lake writer
│   ├── transformations.sql                 # VWAP, volatility, z-score, anomaly flag
│   ├── gold_aggregator.py                  # Delta Lake merge — silver → gold upsert
│   └── snowflake_sink.py                   # 60s micro-batch — gold Delta Lake → Snowflake
│
├── delta/
│   └── schema.py                           # Initialize bronze, silver, gold Delta tables
│
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_market_summary.sql
│   │   │   └── stg_vwap_windows.sql
│   │   └── marts/
│   │       ├── mart_daily_performance.sql
│   │       ├── mart_weekly_anomaly_trends.sql
│   │       ├── mart_symbol_correlations.sql
│   │       └── mart_data_quality_scorecard.sql
│   └── tests/
│       └── assert_vwap_positive.sql
│
├── ai_agent/
│   ├── anomaly_narrator.py                 # Polls Snowflake → Claude API → writes narration
│   ├── nl_sql_agent.py                     # LangChain ReAct agent
│   └── tools.py                            # get_schema, validate_query, run_query,
│                                           # get_data_quality_summary, semantic_search
│
├── vector/
│   ├── embedding_pipeline.py               # NL summaries, chunking, metadata, Pinecone upsert
│   └── vector_tools.py                     # semantic_search LangChain tool definition
│
├── mcp/
│   └── market_pulse_server.py              # MCP server — exposes pipeline data to Claude Desktop
│
├── dashboard/
│   └── chat_app.py                         # Streamlit chat UI for LangChain agent
│
└── tests/
    ├── test_producer.py
    ├── test_transformations.py
    └── test_agent.py
```

---

## The Complete Data Flow

### Every step, from a trade on a stock exchange to an answer in plain English

**9:15am ET — automated startup**

GitHub Actions triggers `market_open.yml` via cron. The Databricks cluster starts automatically. You run `docker-compose up` — Kafka, Zookeeper, and Spark come up locally. The MCP server starts, connecting to Snowflake and making your pipeline data available in Claude Desktop.

**9:20am ET — producer connects**

Your Python producer opens a WebSocket connection to Alpaca and subscribes to trade events for 10-15 symbols: AAPL, NVDA, TSLA, MSFT, AMZN, META, GOOGL, AMD, NFLX, JPM, PYPL, COIN. The connection is persistent — Alpaca will push every trade event the moment it happens without you polling.

**9:30am ET — markets open, ticks start flowing**

The moment NVDA trades anywhere in the US market, Alpaca pushes this to your producer instantly:

```json
{
  "S": "NVDA",
  "p": 891.42,
  "s": 150,
  "t": "2026-07-14T13:31:04.442Z",
  "i": "trade_abc123",
  "x": "C"
}
```

The producer normalizes field names, validates the event — is price a positive finite number, is size a positive integer, is the symbol in your watchlist, is the timestamp within the last 30 seconds. Valid events get serialized to JSON and published to Kafka topic `market-ticks` on the NVDA partition. Invalid events go to `market-ticks-failed` and never enter the pipeline.

**Continuously — Spark processes the stream**

Spark Structured Streaming reads from `market-ticks` in micro-batches every few seconds. Your `transformations.sql` runs on every batch:

For each symbol, Spark groups ticks into one-minute tumbling windows with a ten-second watermark for late data. Within each window it computes VWAP as the sum of price times size divided by total size — weighting each price by how many shares traded at that price. It computes rolling standard deviation of individual trade prices within the window as a volatility measure. Across the last ten windows it computes rolling mean and rolling standard deviation of VWAP for each symbol. The z-score tells you how many standard deviations the current window's VWAP is from that rolling baseline. If the absolute z-score exceeds 2.0, the window is flagged as anomalous. The same computation runs over five-minute windows for a smoother signal.

Results flow into Delta Lake on Databricks in three layers. Raw ticks land in bronze `raw_ticks` exactly as received — permanent historical record, nothing changed. Computed window results land in silver `vwap_windows` — one row per symbol per minute with every computed metric. The gold aggregator runs a Delta Lake merge upsert — for each symbol it takes the latest silver row and merges it into gold `market_summary`, keeping exactly one current-state row per symbol always reflecting the most recent completed window.

Great Expectations runs quality checks at every layer. At bronze: schema enforcement — Delta Lake rejects any event that doesn't match the expected schema. At silver: VWAP sanity checks, minimum trade count per window, null value checks, z-score finite value check. All results write to `DATA_QUALITY_LOG` in Snowflake.

**Every 60 seconds — Snowflake sink**

Databricks Workflows triggers `snowflake_sink.py`. It reads the gold `market_summary` Delta Lake table and upserts into Snowflake's `MARKET_SUMMARY` table — one row per symbol, always current. The silver history syncs to `VWAP_WINDOWS` on a slightly longer cadence for the full time-series record.

**Every 60 seconds — anomaly narrator**

Databricks Workflows triggers `anomaly_narrator.py`. It queries Snowflake for any symbol where `anomaly_count_1h > 0`. For each flagged symbol it pulls the VWAP trend, volume context, and z-score from `VWAP_WINDOWS`, builds a structured context payload, sends it to the Claude API, gets back a two-to-three sentence plain English narration, and writes it back to the `claude_narration` column in `MARKET_SUMMARY`. On the next Tableau refresh that narration appears as a live text card on the dashboard.

**On schedule — dbt runs**

After the Snowflake sink completes, Databricks Workflows triggers the dbt job. dbt reads the raw Snowflake tables and produces four analytical mart tables:

`mart_daily_performance` — aggregates `VWAP_WINDOWS` by symbol by day. Daily high, low, average VWAP, total volume, anomaly count. Pre-computed so Tableau and the agent never have to aggregate millions of raw window rows at query time.

`mart_weekly_anomaly_trends` — anomaly count per symbol per week with week-over-week trend direction. Tells you if a symbol is becoming more or less statistically volatile over time.

`mart_symbol_correlations` — VWAP correlation coefficients between every symbol pair. Computed by joining `VWAP_WINDOWS` to itself on aligned time windows and running a correlation function. Something the LangChain agent genuinely could not compute reliably on the fly.

`mart_data_quality_scorecard` — daily rollup of `DATA_QUALITY_LOG` into a clean quality health summary. Daily pass rate per layer, total failures, symbols affected.

**Every 5 minutes — embedding pipeline**

`embedding_pipeline.py` checks which anomaly narrations and VWAP window summaries were written since the last run. It converts each to natural language text — narrations are already text, window summaries get converted to a sentence like "NVDA traded 450,000 shares at a VWAP of $891.42 in the 2:14pm window, 3.2 standard deviations above its recent baseline, flagged as anomalous." Each text chunk gets embedded using the embedding model and upserted into Pinecone with metadata: symbol, timestamp, z_score, window_size, is_anomaly, session_date.

**Live — Tableau dashboard**

Tableau connects live to Snowflake with 60-second auto-refresh. It queries the dbt mart tables for summary views — no heavy aggregations at query time, dbt already computed everything. The anomaly event table reads from raw `VWAP_WINDOWS`. The Claude narration card reads from `MARKET_SUMMARY`. Four sheets: price and VWAP line chart, volume bar chart, anomaly event table, Claude narration card.

**On demand — LangChain agent**

When you or a business analyst opens the Streamlit chat interface and types a question, it goes to the LangChain ReAct agent. The agent calls `get_schema` to read all Snowflake table definitions — raw tables and dbt mart tables. It reasons about what the question needs, decides which tables and tools are relevant, calls `validate_query` to verify its SQL before execution, calls `run_query` to execute against Snowflake. For questions requiring similarity search — "find past events similar to what NVDA is doing right now" — it calls `semantic_search` against Pinecone instead. It loops through as many steps as needed, synthesizes all results, and returns a plain English answer with reasoning steps visible in an expandable panel. It can answer any question answerable from the data.

**On demand — you via Claude Desktop**

Your MCP server is running and connected to Claude Desktop. You type naturally: "what's happening in the market right now?" Claude calls your MCP server's `market/summary` resource, reads the live `MARKET_SUMMARY` data from Snowflake, and answers directly. No Streamlit, no SQL, no switching tools — just Claude Desktop with live eyes into your pipeline.

**4:05pm ET — automated shutdown**

Markets close. GitHub Actions triggers `market_close.yml`. The Databricks cluster shuts down. Snowflake's warehouse auto-suspends after five minutes idle. `docker-compose down` stops local services. All data from the day persists in Snowflake and Databricks for historical querying.

---

## Delta Lake Medallion Layers

All three layers live on Databricks with ACID transactions, schema enforcement, and time-travel enabled.

### Bronze — `raw_ticks`

Raw events exactly as received from Alpaca. Nothing changed, nothing dropped. Permanent historical record for auditing and reprocessing.

| Column | Type | Description |
|---|---|---|
| symbol | string | Ticker symbol |
| price | double | Trade execution price |
| size | integer | Number of shares traded |
| timestamp | timestamp | Trade execution time (UTC) |
| trade_id | string | Unique trade identifier |
| exchange | string | Exchange code |
| ingested_at | timestamp | When written to bronze |

### Silver — `vwap_windows`

One row per symbol per one-minute window and per five-minute window.

| Column | Type | Description |
|---|---|---|
| symbol | string | Ticker symbol |
| window_start | timestamp | Window open time |
| window_end | timestamp | Window close time |
| window_size | string | "1min" or "5min" |
| vwap | double | Volume-weighted average price |
| total_volume | long | Total shares traded in window |
| trade_count | integer | Number of individual trades |
| price_std | double | Standard deviation of trade prices |
| rolling_mean_vwap | double | Mean VWAP over last 10 windows |
| rolling_std_vwap | double | Std dev of VWAP over last 10 windows |
| z_score | double | (vwap - rolling_mean) / rolling_std |
| is_anomaly | boolean | TRUE when ABS(z_score) > 2.0 |

### Gold — `market_summary`

One row per symbol, always reflecting the latest completed window. Updated by Delta Lake merge upsert every minute. This is the source of truth that syncs to Snowflake.

| Column | Type | Description |
|---|---|---|
| symbol | string | Ticker symbol |
| latest_price | double | Most recent trade price |
| vwap_1m | double | Most recent 1-minute VWAP |
| vwap_5m | double | Most recent 5-minute VWAP |
| volume_1h | long | Total shares traded in last hour |
| anomaly_count_1h | integer | Anomaly flags in last hour |
| max_z_score_1h | double | Highest absolute z-score in last hour |
| claude_narration | string | Claude API plain English explanation |
| last_updated | timestamp | When this row was last upserted |

---

## Snowflake Schema

**Database:** `MARKET_PULSE`
**Schema:** `ANALYTICS`
**Warehouse:** `MARKET_PULSE_WH` (X-Small, auto-suspend 5 minutes idle)

### Raw tables (synced from Databricks)

- `MARKET_SUMMARY` — gold layer, one row per symbol, always current
- `VWAP_WINDOWS` — silver history, full time-series of computed windows
- `DATA_QUALITY_LOG` — Great Expectations results at every layer

### dbt mart tables (computed from raw tables)

- `mart_daily_performance` — daily aggregates per symbol
- `mart_weekly_anomaly_trends` — week-over-week anomaly frequency
- `mart_symbol_correlations` — VWAP correlation coefficients between pairs
- `mart_data_quality_scorecard` — daily quality health summary

Both the LangChain agent and Tableau have access to all seven tables. The agent decides which to query based on the question. dbt marts make common aggregation questions fast and reliable — the agent's SQL stays simple. Raw tables remain available for granular or novel questions the marts don't cover.

---

## dbt Analytical Marts

dbt runs inside Snowflake on a schedule managed by Databricks Workflows, after the Snowflake sink completes. It pre-computes heavy aggregations so neither Tableau nor the LangChain agent has to compute them at query time.

### Why dbt sits here

Before dbt, Tableau and the LangChain agent queried raw Snowflake tables directly. For a daily performance chart, Tableau had to aggregate millions of rows from `VWAP_WINDOWS` on every 60-second refresh. The LangChain agent had to generate complex multi-step SQL to answer questions like "how has NVDA's VWAP trended this week" — increasing the chance of aggregation errors.

dbt pre-computes those answers and materializes them as tables. Tableau reads `mart_daily_performance` and renders instantly. The agent queries a small clean mart with simple SQL. Same answers, dramatically less complexity downstream.

The agent still has full access to all raw tables for any question the marts don't cover. dbt reduces complexity for common patterns — it doesn't restrict what's queryable.

### `mart_daily_performance`

Aggregates `VWAP_WINDOWS` by symbol by day.

```sql
SELECT
  symbol,
  DATE(window_start)                              AS trade_date,
  SUM(total_volume * vwap) / SUM(total_volume)   AS daily_vwap,
  MIN(vwap)                                       AS daily_low_vwap,
  MAX(vwap)                                       AS daily_high_vwap,
  SUM(total_volume)                               AS daily_volume,
  COUNT(CASE WHEN is_anomaly THEN 1 END)          AS anomaly_count,
  MAX(ABS(z_score))                               AS max_z_score
FROM ANALYTICS.VWAP_WINDOWS
WHERE window_size = '1min'
GROUP BY symbol, DATE(window_start)
```

### `mart_weekly_anomaly_trends`

Anomaly count per symbol per week with week-over-week change.

```sql
SELECT
  symbol,
  DATE_TRUNC('week', window_start)               AS week_start,
  COUNT(CASE WHEN is_anomaly THEN 1 END)         AS anomaly_count,
  LAG(COUNT(CASE WHEN is_anomaly THEN 1 END))
    OVER (PARTITION BY symbol ORDER BY
      DATE_TRUNC('week', window_start))          AS prev_week_count,
  anomaly_count - prev_week_count                AS week_over_week_change
FROM ANALYTICS.VWAP_WINDOWS
GROUP BY symbol, DATE_TRUNC('week', window_start)
```

### `mart_symbol_correlations`

VWAP correlation between every symbol pair — computed by joining `VWAP_WINDOWS` to itself on aligned one-minute windows.

```sql
SELECT
  a.symbol                                       AS symbol_a,
  b.symbol                                       AS symbol_b,
  CORR(a.vwap, b.vwap)                          AS vwap_correlation,
  COUNT(*)                                       AS window_count
FROM ANALYTICS.VWAP_WINDOWS a
JOIN ANALYTICS.VWAP_WINDOWS b
  ON a.window_start = b.window_start
  AND a.window_size = b.window_size
  AND a.symbol < b.symbol
WHERE a.window_size = '1min'
GROUP BY a.symbol, b.symbol
HAVING COUNT(*) > 100
```

### `mart_data_quality_scorecard`

Daily quality health summary across all three layers.

```sql
SELECT
  DATE(check_time)                               AS check_date,
  layer,
  COUNT(*)                                       AS total_checks,
  SUM(CASE WHEN passed THEN 1 ELSE 0 END)       AS passed_checks,
  passed_checks / total_checks                   AS pass_rate,
  SUM(dead_letter_count)                         AS total_dead_letters
FROM ANALYTICS.DATA_QUALITY_LOG
GROUP BY DATE(check_time), layer
```

---

## Transformations

All streaming financial logic lives in `streaming/transformations.sql`.

### VWAP formula

```sql
SELECT
  symbol,
  window(timestamp, '1 minute', '10 seconds')   AS window,
  SUM(price * size) / SUM(size)                 AS vwap,
  SUM(size)                                      AS total_volume,
  COUNT(*)                                       AS trade_count,
  STDDEV(price)                                  AS price_std
FROM bronze_stream
GROUP BY symbol, window(timestamp, '1 minute', '10 seconds')
```

### Z-score anomaly detection

```sql
SELECT
  *,
  AVG(vwap)    OVER w                            AS rolling_mean_vwap,
  STDDEV(vwap) OVER w                            AS rolling_std_vwap,
  (vwap - AVG(vwap) OVER w)
    / NULLIF(STDDEV(vwap) OVER w, 0)            AS z_score,
  ABS(
    (vwap - AVG(vwap) OVER w)
    / NULLIF(STDDEV(vwap) OVER w, 0)
  ) > 2.0                                        AS is_anomaly
FROM vwap_base
WINDOW w AS (
  PARTITION BY symbol
  ORDER BY window_start
  ROWS BETWEEN 9 PRECEDING AND CURRENT ROW
)
```

### Watermarking

Ten-second watermark tells Spark how late a trade event can arrive before its window is finalized — accommodating network latency between exchanges and the producer.

---

## Data Quality

### Ingestion — producer validation

Before any event hits Kafka: required fields present, price is a positive finite number, size is a positive integer, symbol is in the watchlist, timestamp is within 30 seconds. Failed events → `market-ticks-failed` dead letter topic.

### Bronze — schema enforcement

Delta Lake rejects any write that doesn't match the expected schema. If Alpaca changes their API format, the pipeline raises an alert rather than silently corrupting downstream data.

### Silver — computed value validation

After each window closes: VWAP within the day's price range, minimum five trades per window, no null VWAP or volume values, z-score is a finite number.

### Gold — quality log

All check results write to Snowflake `DATA_QUALITY_LOG` with columns: `check_time`, `layer`, `check_name`, `symbol`, `passed`, `details`, `dead_letter_count`. Queryable by the LangChain agent — "how many bad ticks did we receive today" is a valid question.

---

## Orchestration

All scheduled jobs managed by Databricks Workflows — the native job scheduler built into Databricks.

### Job dependency graph

```
cluster_start (9:20am ET weekdays via GitHub Actions)
      │
      ▼
gold_aggregator (every 60s)
      │
      ▼
snowflake_sink (every 60s, depends on gold_aggregator)
      │
      ├──► anomaly_narrator (every 60s)
      │
      ├──► dbt_run (after sink, on schedule)
      │         └──► embedding_pipeline (every 5min, after dbt)
      │
      └──► quality_checks (every hour)

cluster_stop (4:05pm ET weekdays via GitHub Actions)
```

All jobs configured with 2 automatic retries and email alert on final failure.

---

## Infrastructure as Code

All cloud infrastructure defined in Terraform and version-controlled in `terraform/`.

### `terraform/databricks.tf`
- Databricks cluster (node type, Spark version, auto-termination 2hrs)
- Delta Lake storage paths
- Databricks Workflow job definitions and schedules
- Job dependency configuration

### `terraform/snowflake.tf`
- Database `MARKET_PULSE` and schema `ANALYTICS`
- Warehouse `MARKET_PULSE_WH` (X-Small, auto-suspend 5 min)
- All raw tables and mart table definitions
- Read-only role for Tableau, read-write role for sink job

```bash
terraform init
terraform plan     # Review what will be created
terraform apply    # Provision everything
```

---

## DevOps & CI/CD

### `ci.yml` — runs on every push to main
1. Install Python dependencies
2. Run full pytest suite
3. Lint `transformations.sql` for syntax errors
4. Run `dbt compile` to validate model SQL
5. Validate Great Expectations suite against sample data
6. Run `terraform validate`

### `market_open.yml` — cron: `20 13 * * 1-5` (9:20am ET Mon-Fri)
Uses Databricks CLI to start the cluster before market open. Triggered by GitHub's servers — no local machine needed.

### `market_close.yml` — cron: `05 21 * * 1-5` (4:05pm ET Mon-Fri)
Uses Databricks CLI to terminate the cluster. Snowflake warehouse auto-suspends on its own after 5 minutes idle.

All API keys stored in GitHub Secrets. Never in the codebase.

---

## AI Components

### Anomaly Narrator (`ai_agent/anomaly_narrator.py`)

A live pipeline component running inside Databricks Workflows every 60 seconds. Not a dev tool — an embedded AI component.

**Loop:**
1. Queries Snowflake `MARKET_SUMMARY` for symbols with `anomaly_count_1h > 0`
2. Pulls VWAP trend, volume context, and z-score from `VWAP_WINDOWS`
3. Builds a structured context payload
4. Sends to Claude API
5. Writes plain English narration back to `claude_narration` column in Snowflake
6. Narration appears as live text card in Tableau on next 60-second refresh

**Example narration:**
> *NVDA saw a 3.2σ volume spike at 2:14pm alongside a 1.9% price drop across 3 consecutive windows. The anomaly persisted longer than typical single-window noise, consistent with a large institutional sell order rather than a transient data artifact.*

**Claude API prompt structure:**

```python
prompt = f"""
You are a quantitative market analyst. Analyze this real-time market event:

Symbol: {symbol}
Window: {window_start} to {window_end}
Current VWAP: ${vwap:.2f}
Z-Score: {z_score:.2f} standard deviations from 10-window baseline
Total Volume: {total_volume:,} shares
Price Std Dev: {price_std:.4f}
Rolling Baseline VWAP: ${rolling_mean_vwap:.2f}
Anomaly windows in last hour: {anomaly_count_1h}
Recent VWAP trend (last 5 windows): {recent_trend}

In 2-3 sentences, explain what this anomaly likely indicates in plain English.
Be specific about direction, magnitude, and probable cause.
Avoid speculation beyond what the data supports.
"""
```

---

## LangChain NL-SQL Agent

### How it works

Uses LangChain's ReAct (Reasoning and Acting) pattern. On every step:
- **Thought** — what it's reasoning about and why
- **Action** — which tool to call
- **Observation** — the tool result
- Repeats until **Final Answer**

Claude is the reasoning engine. LangChain manages the loop.

### Tools (`ai_agent/tools.py`)

**`get_schema`** — reads all Snowflake table definitions including dbt marts. Called first on almost every question.

**`validate_query(sql)`** — checks every column name and table reference against schema before execution. Prevents hallucinated column names from ever reaching Snowflake.

**`run_query(sql)`** — executes SQL against Snowflake, returns formatted results.

**`get_data_quality_summary`** — queries `mart_data_quality_scorecard`. Called when questions involve data health.

**`semantic_search(query)`** — queries Pinecone for semantically similar historical narrations. Called when questions require similarity rather than exact SQL matching.

### What you can ask — anything in the data

Single-step SQL queries:
- *"Show me AAPL's VWAP for the last hour"*
- *"How many anomalies were flagged today?"*
- *"Which symbol had the highest volume at 2pm?"*
- *"How many bad ticks did we receive this morning?"*
- *"What is NVDA's correlation with AMD this week?"*

Multi-step reasoning:
- *"Is anything unusual happening right now?"*
- *"Which symbol should I be watching most closely and why?"*
- *"Has today been more volatile than yesterday?"*
- *"Is NVDA's behavior consistent with selling pressure or a technical glitch?"*

Semantic similarity (hits Pinecone):
- *"Find past events similar to what NVDA is doing right now"*
- *"Have we seen this kind of volume pattern in TSLA before?"*
- *"What happened the last time AAPL had a 3σ anomaly?"*

dbt mart queries (fast pre-aggregated answers):
- *"How has NVDA's daily VWAP trended this week?"*
- *"Which symbols have had increasing anomaly frequency over the last month?"*
- *"Show me the data quality scorecard for this week"*

### Example multi-step reasoning trace

```
User: Is anything unusual happening in the market right now?

Thought: Check for recent anomaly flags across all symbols.
Action: run_query(SELECT symbol, z_score, vwap, total_volume, window_start
                  FROM ANALYTICS.VWAP_WINDOWS
                  WHERE window_start >= DATEADD('minute',-30,CURRENT_TIMESTAMP())
                  AND is_anomaly = TRUE ORDER BY ABS(z_score) DESC)
Observation: NVDA 3.2σ, TSLA 2.4σ

Thought: NVDA is the stronger signal. Check its recent trend.
Action: run_query(SELECT window_start, vwap, total_volume, z_score
                  FROM ANALYTICS.VWAP_WINDOWS WHERE symbol = 'NVDA'
                  AND window_start >= DATEADD('hour',-2,CURRENT_TIMESTAMP())
                  ORDER BY window_start ASC)
Observation: Steady 90 minutes, sharp drop in last 3 windows

Thought: Check if the anomaly narrator already characterized this.
Action: run_query(SELECT claude_narration FROM ANALYTICS.MARKET_SUMMARY
                  WHERE symbol = 'NVDA')
Observation: "3.2σ volume spike at 2:14pm, 1.9% price drop"

Thought: Check if we've seen similar NVDA behavior before.
Action: semantic_search("NVDA volume spike price drop institutional selling")
Observation: 2 similar events found — March 15 (3.1σ), Feb 8 (2.8σ)

Thought: Check TSLA to compare patterns.
Action: run_query(SELECT window_start, vwap, total_volume FROM ANALYTICS.VWAP_WINDOWS
                  WHERE symbol = 'TSLA' ORDER BY window_start DESC LIMIT 5)
Observation: Volume elevated, price flat

Thought: I have enough for a complete reasoned answer.
Final Answer: Two symbols showing unusual behavior. NVDA is the stronger
signal at 3.2σ — volume spike with price decline across 3 consecutive windows
is consistent with institutional selling. Similar events occurred on March 15
and February 8. TSLA at 2.4σ shows elevated volume without price decline,
suggesting accumulation rather than distribution. Events appear independent.
```

---

## RAG & Vector Layer

### Embedding pipeline (`vector/embedding_pipeline.py`)

Runs every 5 minutes via Databricks Workflows after the anomaly narrator completes.

**What gets embedded:**

Anomaly narrations — already natural language text, one embedding per narration.

VWAP window summaries — raw numerical data converted to natural language before embedding: *"NVDA traded 450,000 shares at a VWAP of $891.42 in the 2:14pm window, 3.2 standard deviations above its recent baseline, flagged as anomalous."*

**Chunking strategy:** Narrations are self-contained under 500 tokens — no chunking needed, one embedding per narration. Window summaries are converted to single-sentence natural language summaries — one embedding per window.

**Metadata tagging:** Every vector stored in Pinecone includes: `symbol`, `timestamp`, `z_score`, `window_size`, `is_anomaly`, `session_date`, `embedding_model_version`. Metadata enables filtered vector search — "find events similar to this one but only for NVDA in the last month."

**Incremental upsert:** Tracks which records have been embedded using an `embedded_at` timestamp column in Snowflake. Only processes new records since the last run. Uses Snowflake row ID as the Pinecone vector ID so re-embedding updates rather than duplicates.

### Pinecone index

- Index: `market-pulse-narrations`
- Dimensions: 1536 (text-embedding-3-small)
- Metric: cosine similarity
- Namespace by symbol for filtered retrieval

---

## MCP Server

### What it is

`mcp/market_pulse_server.py` is a Python server implementing Anthropic's Model Context Protocol — an open standard that defines how AI models connect to external data sources. You connect it to Claude Desktop, and Claude Desktop gains live access to your pipeline data as context.

### What it exposes

**`market/summary`** — returns current state of all symbols from `MARKET_SUMMARY`. Latest price, VWAP, volume, anomaly count, Claude narration for every symbol right now.

**`market/anomalies`** — returns all active anomaly events from `VWAP_WINDOWS` in the last hour. Symbol, timestamp, z-score, VWAP deviation, narration.

**`market/quality`** — returns the latest quality scorecard from `mart_data_quality_scorecard`. Pass rates by layer, any active failures.

### Who uses it — you

The primary consumer of the MCP server is you, through Claude Desktop. During market hours you ask Claude naturally:

*"What's happening in the market right now?"* — Claude calls `market/summary`, reads the live Snowflake data, answers directly.

*"Which symbol has been cleanest today?"* — Claude reads the summary and tells you.

*"Is my data quality looking good?"* — Claude pulls the quality scorecard and reports.

No Streamlit, no SQL, no switching tools. Claude Desktop with live eyes into your pipeline.

### How it differs from the LangChain agent

The LangChain agent is an active reasoning system that takes a question, decides what tools to call, reasons across multiple steps, and synthesizes an answer. It lives in the Streamlit chat app — the interface you'd give to a business analyst or teammate.

The MCP server is a passive data provider. It exposes structured data in a standardized format and waits for a client to request it. Claude Desktop, Cursor, or any future MCP-compatible tool can connect without custom integration code. That's you using your own pipeline as context in your day-to-day AI workflow.

### Why it matters for the job

The job description specifically calls out MCP servers as a responsibility. Most candidates have never built one. A working MCP server exposing a real-time streaming financial pipeline to Claude Desktop is direct, verifiable hands-on experience with exactly what that bullet asks about — and it's demoed live in an interview by opening Claude Desktop and asking a market question.

---

## Tableau Dashboard

Connects live to Snowflake with 60-second auto-refresh. Four sheets:

**Price + VWAP Chart** — line chart showing latest price and both VWAP overlays (1-minute and 5-minute) per symbol. Reads from `MARKET_SUMMARY`. Symbol selector dropdown.

**Volume Bar Chart** — daily volume per symbol from `mart_daily_performance`, color-coded by anomaly count.

**Anomaly Event Table** — every `is_anomaly = TRUE` row from `VWAP_WINDOWS` in the last hour. Symbol, window time, z-score, VWAP deviation. Sorted by recency.

**Claude Narration Card** — the `claude_narration` column from `MARKET_SUMMARY` as a live text feed per symbol. Updates every 60 seconds.

---

## Build Timeline

6 weeks at 4-6 hours per day. Hardest week is Week 3 (Spark Structured Streaming).

### Week 1 — Infrastructure & Environment

| Day | Task |
|---|---|
| 1 | Install Docker Desktop, Claude Code. Set up Databricks Community Edition, Snowflake trial, Alpaca free account. Create GitHub repo. |
| 2 | Write `terraform/databricks.tf`. `terraform plan`, understand output, `terraform apply`. Verify cluster in Databricks UI. |
| 3 | Write `terraform/snowflake.tf`. Provision database, schema, warehouse, all tables, roles. Verify in Snowflake UI. |
| 4 | Docker Compose with Kafka and Zookeeper. Get services running with health checks. Understand Kafka concepts: topics, partitions, offsets, consumer groups. |
| 5 | GitHub Actions — ci.yml, market_open.yml, market_close.yml. Configure GitHub Secrets. |
| 6 | Reading day — no coding. Study Kafka fundamentals, Spark Structured Streaming concepts, Delta Lake medallion architecture. |

### Week 2 — Data Ingestion & Kafka

| Day | Task |
|---|---|
| 1 | Write `alpaca_producer.py` — WebSocket connection, subscribe to symbols. Print raw ticks to terminal first. |
| 2 | Add Kafka publishing. Write a simple consumer that reads from `market-ticks` and prints events. Watch live ticks — this is the streaming click moment. |
| 3 | Add reconnection logic, dead letter routing, field validation. Write `test_producer.py`. |
| 4 | Run the producer for a full hour. Study the data — volume, price ranges, tick frequency per symbol. |
| 5 | Reading day — Spark Structured Streaming documentation. Batch vs streaming DataFrames, watermarks, checkpointing. |
| 6 | Buffer. Review all producer code. Explain every line without notes. |

### Week 3 — Spark Structured Streaming + Delta Lake (hardest week)

| Day | Task |
|---|---|
| 1 | Write `stream_processor.py`. Read from Kafka → write raw events to bronze. Verify bronze table in Databricks UI. |
| 2 | Write VWAP formula in `transformations.sql` for 1-minute window only. Verify with unit tests before adding anything else. |
| 3 | Add 5-minute window, rolling std dev, z-score calculation. Understand every line. |
| 4 | Add `is_anomaly` flag, watermarking, wire into silver table. Verify computed values. |
| 5 | Write `gold_aggregator.py`. Delta Lake merge upsert silver → gold. Understand why merge instead of append. |
| 6 | Buffer and debugging. Stabilize full bronze → silver → gold flow running for several continuous hours. |

### Week 4 — Snowflake + dbt + Databricks Workflows + Data Quality

| Day | Task |
|---|---|
| 1 | Write `snowflake_sink.py`. Read gold Delta Lake → upsert Snowflake. Verify live row updates in Snowflake UI. |
| 2 | Set up dbt project. Write staging models and first mart — `mart_daily_performance`. Run `dbt run`, verify output in Snowflake. |
| 3 | Write remaining dbt marts — weekly trends, symbol correlations, quality scorecard. |
| 4 | Configure Databricks Workflows — all job definitions, schedules, dependency graph, cluster lifecycle. |
| 5 | Great Expectations suite across all three layers. Wire results to `DATA_QUALITY_LOG`. |
| 6 | Buffer. Run full pipeline for a complete market session. Fix anything flaky. |

### Week 5 — AI Components + LangChain Agent + MCP Server

| Day | Task |
|---|---|
| 1 | Write `anomaly_narrator.py`. Verify Claude narrations appearing in Snowflake. |
| 2 | Write `tools.py` — all five LangChain tool definitions. Write descriptions yourself. Test each function independently. |
| 3 | Write `nl_sql_agent.py`. Test with simple single-query questions. |
| 4 | Test multi-step reasoning in verbose mode. Iterate on tool descriptions until agent reasons reliably. |
| 5 | Write `chat_app.py` — Streamlit interface with reasoning steps visible. |
| 6 | Write `market_pulse_server.py` — MCP server exposing the three resources. Connect to Claude Desktop and verify. |

### Week 6 — Vector Layer + Tableau + Tests + Polish

| Day | Task |
|---|---|
| 1 | Write `embedding_pipeline.py` and `vector_tools.py`. Verify narrations landing in Pinecone. Test `semantic_search` tool. |
| 2 | Connect Tableau to Snowflake. Build price + VWAP chart and volume bar chart. |
| 3 | Build anomaly event table and Claude narration card. Assemble dashboard. Configure 60-second refresh. |
| 4 | Full test suite. Run Claude Code automated fix loop. |
| 5 | Write complete README. AI-Driven Development section with every Claude Code prompt. |
| 6 | Record demo video. Clean up GitHub repo. Final commit. Project complete. |

---

## Setup & Installation

### Prerequisites

- Docker Desktop
- Python 3.11+
- Terraform CLI → [terraform.io](https://www.terraform.io/downloads)
- Node.js (for Claude Code: `npm install -g @anthropic/claude-code`)
- Free Alpaca account → [alpaca.markets](https://alpaca.markets)
- Databricks Community Edition → [community.cloud.databricks.com](https://community.cloud.databricks.com)
- Snowflake free trial → [snowflake.com/free-trial](https://www.snowflake.com/free-trial)
- Pinecone free account → [pinecone.io](https://www.pinecone.io)
- Tableau Desktop (free with `.edu` email) → [tableau.com/academic](https://www.tableau.com/academic/students)
- Claude Desktop → [claude.ai/download](https://claude.ai/download)

### Environment Variables

Create `.env` in project root — **never commit this file**:

```bash
# Alpaca
ALPACA_API_KEY=your_alpaca_key
ALPACA_API_SECRET=your_alpaca_secret

# Anthropic
ANTHROPIC_API_KEY=your_claude_api_key

# Databricks
DATABRICKS_HOST=https://community.cloud.databricks.com
DATABRICKS_TOKEN=your_databricks_token

# Snowflake
SNOWFLAKE_ACCOUNT=your_account_identifier
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_DATABASE=MARKET_PULSE
SNOWFLAKE_SCHEMA=ANALYTICS
SNOWFLAKE_WAREHOUSE=MARKET_PULSE_WH

# Pinecone
PINECONE_API_KEY=your_pinecone_key
PINECONE_INDEX_NAME=market-pulse-narrations

# Kafka (local Docker)
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

### Provision Infrastructure

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

### Install Python Dependencies

```bash
pip install -r requirements.txt
```

### Set up dbt

```bash
cd dbt
dbt deps
dbt debug    # Verify Snowflake connection
dbt run      # Run all models
```

### Connect MCP Server to Claude Desktop

Add to Claude Desktop's MCP config:

```json
{
  "mcpServers": {
    "market-pulse": {
      "command": "python",
      "args": ["path/to/mcp/market_pulse_server.py"]
    }
  }
}
```

---

## Running the Platform

### Daily startup

```bash
# 1. Start local infrastructure
docker-compose up -d

# 2. Verify healthy
docker-compose ps

# 3. Initialize Delta Lake tables (first run only)
python delta/schema.py

# 4. Start Alpaca producer
python producer/alpaca_producer.py

# 5. Start Spark stream processor
spark-submit \
  --packages io.delta:delta-core_2.12:2.4.0,\
org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  streaming/stream_processor.py

# 6. Start MCP server
python mcp/market_pulse_server.py

# 7. Start Streamlit agent chat interface
streamlit run dashboard/chat_app.py
```

Databricks Workflows handles everything else: gold aggregator, Snowflake sink, anomaly narrator, dbt runs, embedding pipeline, quality checks, and cluster lifecycle.

### Daily shutdown

```bash
docker-compose down
# Databricks cluster auto-terminates at 4:05pm ET via GitHub Actions
# Snowflake warehouse auto-suspends after 5 minutes idle
```

### Connect Tableau

Tableau Desktop → Connect → Snowflake → authenticate → select `MARKET_PULSE` database → `ANALYTICS` schema → Live connection → 60-second refresh.

---

## Testing

```bash
pytest tests/ -v

# Claude Code automated fix loop
claude "run all tests in /tests, fix any failures, and rerun until the full suite passes"
```

| File | What it tests |
|---|---|
| `test_producer.py` | Tick serialization, field validation, dead letter routing |
| `test_transformations.py` | VWAP formula against known inputs, z-score math, anomaly flag at 2.0σ threshold, zero-volume edge case |
| `test_agent.py` | SQL accuracy against schema, column hallucination detection, multi-step reasoning on 10 sample questions, semantic search returns relevant results |

---

## AI-Driven Development

This project was built using Claude Code as the primary AI-assisted development workflow. Every interaction is documented here as proof of AI-driven engineering practice.

### Phase 0 — Project scaffolding

```
claude "scaffold a real-time market data pipeline called market-pulse with Kafka,
Zookeeper, Spark Structured Streaming, Delta Lake on Databricks, a Snowflake serving
layer, dbt for analytical marts, a LangChain NL-SQL agent, a Pinecone vector database,
and an MCP server. Create the full directory structure, docker-compose.yml with health
checks, terraform/ directory with placeholder .tf files, .github/workflows/ directory,
dbt/ project structure, vector/ and mcp/ directories, and empty placeholder Python
files for each component."
```

### Phase 1 — Terraform HCL

```
claude "write Terraform HCL for databricks.tf that defines a Databricks cluster
with auto-termination after 120 minutes, Spark 3.4.0, and Databricks Workflows
with jobs for: gold_aggregator, snowflake_sink, anomaly_narrator, dbt_run,
embedding_pipeline, and quality_checks — each with appropriate schedules and
dependency ordering"
```

```
claude "write Terraform HCL for snowflake.tf that defines database MARKET_PULSE,
schema ANALYTICS, X-Small warehouse with auto-suspend after 5 minutes, raw tables
MARKET_SUMMARY and VWAP_WINDOWS and DATA_QUALITY_LOG, and placeholder mart tables
for dbt output — with read-only role for Tableau and read-write role for the sink job"
```

### Phase 1 — GitHub Actions workflows

```
claude "write three GitHub Actions workflows: ci.yml that runs pytest, SQL linting,
dbt compile, and terraform validate on every push to main; market_open.yml with
cron for 9:20am ET Monday-Friday starting the Databricks cluster via Databricks CLI;
and market_close.yml for 4:05pm ET terminating the cluster. Use GitHub Secrets."
```

### Phase 3 — Spark SQL transformations

```
claude "write Spark SQL that reads from a Kafka stream of stock trade events with
fields symbol, price, size, timestamp. Compute VWAP over 1-minute and 5-minute
tumbling windows with a 10-second watermark. Add a boolean is_anomaly flag when
price deviates more than 2 standard deviations from a 10-window rolling mean.
Handle the zero-standard-deviation edge case with NULLIF."
```

Generated initial `transformations.sql`. Validated VWAP formula manually. Refined watermark value independently.

### Phase 4 — dbt models

```
claude "write dbt SQL models for four marts: mart_daily_performance aggregating
VWAP_WINDOWS by symbol and day, mart_weekly_anomaly_trends with week-over-week
change using LAG, mart_symbol_correlations using a self-join on VWAP_WINDOWS with
the Snowflake CORR function, and mart_data_quality_scorecard rolling up
DATA_QUALITY_LOG by day and layer"
```

Reviewed all SQL logic independently before running.

### Phase 5 — LangChain tool definitions

```
claude "write LangChain tool definitions using the @tool decorator for five tools:
get_schema, validate_query, run_query, get_data_quality_summary, and semantic_search.
Each needs a clear plain English description that helps Claude decide when to call it
versus the others."
```

Generated `ai_agent/tools.py`. **Rewrote all five tool descriptions manually.**

### Phase 5 — Great Expectations suite

```
claude "set up Great Expectations for data quality checks across three layers of a
streaming pipeline. Bronze: non-null fields, price range, size positive. Silver: VWAP
within day range, trade_count >= 5, z_score finite. Write the expectation suite and a
runner that writes pass/fail results to a Snowflake table DATA_QUALITY_LOG."
```

### Phase 5 — MCP server

```
claude "write a Python MCP server using the Anthropic MCP SDK that exposes three
resources: market/summary returning current state from Snowflake MARKET_SUMMARY,
market/anomalies returning active anomaly events from VWAP_WINDOWS in the last hour,
and market/quality returning the latest data quality scorecard from
mart_data_quality_scorecard"
```

### Phase 6 — Embedding pipeline

```
claude "write an incremental embedding pipeline that pulls anomaly narrations and
VWAP window summaries from Snowflake that have not yet been embedded (tracked by
embedded_at timestamp), converts window summaries to natural language sentences,
generates embeddings using text-embedding-3-small, and upserts to Pinecone with
metadata: symbol, timestamp, z_score, window_size, is_anomaly, session_date,
embedding_model_version. Use the Snowflake row ID as the Pinecone vector ID."
```

### Phase 8 — Automated test loop

```
claude "run all tests in /tests, identify any failures, patch the relevant source
files to fix them, and rerun until the full test suite passes"
```

Ran 3 iterations: fixed VWAP zero-volume edge case, fixed Snowflake column name casing mismatch in sink, fixed LangChain tool return type error.

---

## RAG Design Decisions

This section documents deliberate design choices made in the RAG and embedding layer — written for interview preparation and architectural transparency.

### Why cosine similarity over dot product

Anomaly narrations vary in length. Longer narrations produce higher-magnitude embeddings which would inflate dot product scores. Cosine similarity normalizes for magnitude and measures directional similarity — two narrations that describe the same pattern of behavior score high regardless of length. This is the correct metric for semantic similarity over text of varying length.

### Why 1536 dimensions

Using `text-embedding-3-small` at 1536 dimensions. Large enough to capture nuanced financial language distinctions — "institutional selling" vs "retail panic" vs "technical correction" should have meaningfully different embeddings. Small enough to keep Pinecone query latency under 50ms and storage costs negligible on the free tier.

### Chunking decision — no chunking for narrations

Each anomaly narration is a self-contained 2-3 sentence analysis under 200 tokens. Chunking would split coherent analytical statements across vectors, destroying their meaning. One narration = one vector. The atomic unit of meaning here is the complete narration, not a sentence.

### Why window summaries are converted to natural language before embedding

Embedding raw numerical data — `{"vwap": 891.42, "z_score": 3.2, "volume": 450000}` — produces embeddings that cluster by numerical magnitude rather than semantic meaning. Two different symbols with similar numbers would appear similar even if they describe fundamentally different market events. Converting to natural language — *"NVDA traded 450,000 shares at a VWAP of $891.42, 3.2 standard deviations above baseline"* — preserves the numerical information while encoding semantic meaning. The embedding model understands that "institutional selling" and "large block sell order" are similar concepts.

### Metadata tagging strategy

Every vector stores: `symbol`, `timestamp`, `z_score`, `window_size`, `is_anomaly`, `session_date`, `embedding_model_version`.

`symbol` enables filtered search — "find similar events but only for NVDA" doesn't need to scan the entire index.

`embedding_model_version` enables model upgrades — when upgrading to a better embedding model, filter by version to re-embed only old vectors without touching new ones.

`session_date` enables temporal filtering — "find similar events in the last 3 months" without a full index scan.

### Prompt context management

Initial anomaly narrator prompts returning generic narrations like "an unusual event occurred in this stock." Structured labeled fields with pre-computed trend data produced specific actionable analysis. The lesson: LLMs need context scaffolding, not raw data dumps. The prompt structure now labels every field explicitly, provides the recent trend as a formatted sequence rather than raw timestamps and numbers, and frames the task with domain-specific role priming ("quantitative market analyst"). This is documented here because it maps directly to the job description's "understanding prompt context management and how data structure impacts AI model output quality" bullet.

---

## Resume Bullets

> Built a real-time financial intelligence platform ingesting live market data via Alpaca WebSocket into Apache Kafka, processing tick-level trade events through Spark Structured Streaming with Spark SQL to compute VWAP, rolling volatility, and z-score anomaly detection across 1-minute and 5-minute tumbling windows.

> Architected a Delta Lake medallion lakehouse on Databricks with bronze, silver, and gold layers implementing ACID transactions and schema enforcement, syncing aggregated gold state to Snowflake every 60 seconds as the central serving layer — all cloud resources provisioned and version-controlled via Terraform with Databricks Workflows orchestrating all job dependencies and cluster lifecycle.

> Built dbt analytical mart models on Snowflake — daily performance, weekly anomaly trends, symbol VWAP correlations, and data quality scorecards — pre-computing heavy aggregations to reduce query complexity for downstream Tableau dashboards and the LangChain agent.

> Built a LangChain ReAct agent powered by Claude that enables natural language querying across all Snowflake tables and dbt marts — autonomously reasoning across multiple queries, validating generated SQL against live schema, calling Pinecone for semantic similarity search, and synthesizing plain English answers with analyst-grade multi-step reasoning.

> Built an end-to-end RAG pipeline embedding Claude anomaly narrations and VWAP window summaries into Pinecone with deliberate chunking strategy, metadata tagging for filtered retrieval, and incremental upsert tracking — enabling semantic search over historical market events as a hybrid retrieval layer alongside SQL.

> Built an MCP server exposing live Snowflake market data through Anthropic's Model Context Protocol, enabling direct natural language access to real-time pipeline data through Claude Desktop — and embedded Claude API as a live pipeline component generating real-time anomaly narrations written back to Snowflake every 60 seconds.

> Implemented end-to-end data quality validation using Great Expectations across all three medallion layers with dead letter routing at ingestion, schema enforcement at bronze, and computed value sanity checks at silver — results written to a queryable Snowflake quality log surfaced in Tableau and accessible to the LangChain agent.

> Developed using Claude Code as the primary AI-assisted engineering workflow — scaffolding the full project structure, generating Terraform HCL for Databricks and Snowflake, writing LangChain and dbt boilerplate, and running automated test-fix-rerun loops — while independently owning all financial logic, agent tool design, RAG architecture decisions, and prompt engineering.

