# Real-Time Financial Intelligence Platform

A real-time streaming data platform that ingests live stock market data the moment trades happen, processes and analyzes it with Spark Structured Streaming running inside Databricks, lands it in a Delta Lake medallion lakehouse, syncs it into Snowflake as the central source of truth, transforms it into analytical marts with dbt, and makes it accessible through four intelligent interfaces — a Tableau visual dashboard, a conversational LangChain NL-SQL agent, a Pinecone-powered semantic search layer, and an MCP server that gives you direct access to your live pipeline data through Claude Desktop.

Built using Claude Code as the primary AI-assisted development workflow, with Claude API embedded as two distinct live pipeline components.

> **Architecture note.** This project runs on a fully free/low-cost cloud stack. Two design facts shape everything below and are worth stating up front:
>
> 1. **Kafka runs in the cloud (Confluent Cloud), not on your laptop.** Spark runs *inside Databricks*, and Databricks Free Edition is serverless — cloud compute cannot reach a Kafka broker sitting on `localhost`. So the message queue lives in Confluent Cloud where Databricks can consume from it. Only the lightweight Alpaca producer runs locally.
> 2. **This is real-time stream processing with a micro-batch serving layer.** Ingestion → Kafka → Spark → Delta is genuinely real-time (trades processed the moment they happen). The copy from Delta into Snowflake is a *tunable* micro-batch: **60 seconds while demoing** (live-feeling dashboard) and **5 minutes when idle** (to minimize Snowflake credit burn). The real-time streaming core never changes — only how often the warehouse serving copy refreshes.

---

## Table of Contents

- [What We're Solving](#what-were-solving)
- [Data Source & Market Structure](#data-source--market-structure)
- [Architecture Overview](#architecture-overview)
- [Complete Stack](#complete-stack)
- [Where Everything Runs](#where-everything-runs)
- [Cost & Free-Tier Strategy](#cost--free-tier-strategy)
- [Real-Time vs. Serving Freshness](#real-time-vs-serving-freshness)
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
- [Build Phases](#build-phases)
- [Build Timeline](#build-timeline)
- [Setup & Installation](#setup--installation)
- [Running the Platform](#running-the-platform)
- [Testing](#testing)
- [AI-Driven Development](#ai-driven-development)
- [RAG Design Decisions](#rag-design-decisions)
- [Resume Bullets](#resume-bullets)

---

## What We're Solving

Traditional market data tools give you two things: raw price feeds you have to analyze yourself, or pre-built dashboards that only show what someone else decided was important. Neither is intelligent.

This platform solves three specific gaps:

**The analysis gap.** Raw tick data — thousands of individual trades per minute — is meaningless without context. You need to know not just what the price is, but whether it's behaving unusually relative to its own recent history. The platform computes this automatically in real time — VWAP, volatility, and statistical anomaly detection running continuously on every symbol every minute.

**The accessibility gap.** Even with computed metrics, a business analyst still needs to know SQL and know the schema to ask questions. The LangChain NL-SQL agent eliminates this — anyone types a plain English question and gets back an answer with analyst-grade reasoning, no SQL knowledge required. The MCP server goes further — you as the builder can ask Claude Desktop questions about your live pipeline data directly, without switching tools.

**The explanation gap.** When something unusual happens in the market, you get a flag but no explanation. The Claude anomaly narrator reads the statistical context and writes a plain English explanation of what happened and what it likely means — automatically, written back into the warehouse where Tableau surfaces it as a live text card.

---

## Data Source & Market Structure

The platform streams live US equity trades from the **Alpaca WebSocket API (free tier)**. Understanding exactly what that free feed is — and isn't — is essential to reading every number in this project honestly.

### The IEX slice

US stocks don't trade in one place. A given stock trades across ~16 exchanges (NYSE, Nasdaq, IEX, Cboe, …) plus off-exchange venues. By law, every trade on every venue is reported to a consolidated feed called the **SIP** (Securities Information Processor) — the complete "tape" that Yahoo/Google prices come from.

**Alpaca's free tier streams only the IEX direct feed** — the trades that executed on the IEX exchange, which is roughly **2–3% of total US volume**. Alpaca's paid tier (~$99/mo) provides the full SIP. This project deliberately uses the free IEX feed.

What that means:

| Property | Reality on the free IEX feed |
|---|---|
| Real-time? | **Yes** — genuine WebSocket push, trades arrive the instant they execute on IEX. Not delayed, not polled. |
| Volume | **~2–3% of true volume.** Reported share volume is understated vs. Yahoo/Google. |
| AAPL trade count | **~10,000–30,000 trades/day** (≈0.5–1.5 trades/sec average, bursty at open/close, sparse midday) |
| All ~12 symbols combined | **~50,000–150,000 trades/day** into Kafka |
| Live hours | **Weekdays 9:30am–4:00pm ET only.** After-hours is a trickle; midday is the slowest. Best "streaming click moment" is right at the 9:30am open. |

**Why this is fine — and why anomaly detection still works.** The z-score compares each window's IEX-VWAP against the rolling mean of the *same* stock's IEX-VWAP. It's always IEX-to-IEX — internally consistent. Anomaly detection cares about deviation from a self-consistent baseline, not absolute market-wide correctness, so it behaves correctly on a 2–3% sample. VWAP is the volume-weighted average of *IEX* trades, so it tracks the shape of the real VWAP for liquid names but won't match absolute market figures.

**The honest one-liner** (for a dashboard footnote or interview): *"The free tier streams the IEX feed, ~2–3% of consolidated volume; the pipeline is feed-agnostic and would ingest the full SIP unchanged with a paid key."*

### Watchlist

AAPL, NVDA, TSLA, MSFT, AMZN, META, GOOGL, AMD, NFLX, JPM, PYPL, COIN. Mega-caps (AAPL/NVDA/TSLA/AMD) fill windows comfortably; thinner names (PYPL, COIN) will occasionally produce windows with fewer than 5 trades midday — which is exactly what the silver-layer `trade_count >= 5` quality check exists to catch.

---

## Architecture Overview

```
[ LOCAL — your laptop ]
Alpaca WebSocket API (free / IEX feed)
        │
        ▼
alpaca_producer.py  (validate · normalize · publish)
        │
        │  ═══════════ crosses into the cloud ═══════════
        ▼
[ CLOUD ]
Confluent Cloud — Apache Kafka (managed)
topic: market-ticks · partitioned by symbol
dead letter: market-ticks-failed
        │
        ▼
Databricks (serverless) — Spark Structured Streaming
+ Spark SQL transforms
VWAP · volatility · z-score · anomaly detection
        │
        ▼
Databricks — Delta Lake Medallion Lakehouse
  ├── Bronze:  raw_ticks
  ├── Silver:  vwap_windows
  └── Gold:    market_summary
        │
        ▼ Databricks Workflows — micro-batch sink
        │   (60s while demoing · 5min when idle)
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
(extract NL-SQL      Pipeline      (you + Claude
 or live) Agent      → Pinecone    Desktop)
         (Streamlit) (OpenAI embed)

Claude API:  anomaly narrator + NL-SQL reasoning engine
OpenAI API:  text-embedding-3-small (RAG vectors only)
Terraform:   Snowflake infra as code (Databricks: see note)
GitHub Actions: CI · equity market-hours cron
Claude Code: scaffold · debug · test loop
```

**Reading the diagram:** everything above the `═══` line runs on your laptop (just the small producer); everything below runs in the cloud. Spark lives *inside* Databricks, not locally — see [Where Everything Runs](#where-everything-runs).

---

## Complete Stack

| Layer | Tool | Purpose | Cost |
|---|---|---|---|
| Data source | Alpaca WebSocket API (free / IEX) | Live stock trade events | Free |
| Message queue | **Confluent Cloud** (managed Kafka) | Durable event streaming, cloud-reachable by Databricks | Free tier |
| Stream processor | Spark Structured Streaming (**inside Databricks, serverless**) | Real-time windowed aggregations | Free (Databricks Free Edition) |
| Transformations | Spark SQL | VWAP, volatility, anomaly detection | Free |
| Lakehouse | Databricks **Free Edition** + Delta Lake | Medallion architecture, ACID transactions | Free (serverless, quota-limited) |
| Orchestration | Databricks Workflows | Job scheduling, retries, dependencies | Free (built into Free Edition) |
| Data quality | Great Expectations | Quality checks at every layer | Free |
| Warehouse transforms | dbt (Core) | Analytical mart models in Snowflake | Free |
| Data warehouse | Snowflake | Central source of truth, serving layer | $0 during trial; ~$3–6/day active if optimized |
| AI reasoning | Claude API | Anomaly narration + NL-SQL reasoning engine | ~$5–15 total |
| Embeddings | **OpenAI** `text-embedding-3-small` | RAG vectors for semantic search | ~$1 total |
| IaC | Terraform | Snowflake provisioned as code (Databricks: see note) | Free |
| CI/CD | GitHub Actions | Tests on push, equity market-hours automation | Free |
| Visual dashboard | Tableau Desktop | Charts, anomaly feed, narration card | Free (student) |
| Agent framework | LangChain | ReAct NL-SQL agent loop and tool orchestration | Free |
| Agent interface | Streamlit | Conversational chat UI | Free |
| Vector database | Pinecone | Semantic search over anomaly narrations | Free tier |
| AI context protocol | MCP Server | Exposes pipeline data to Claude Desktop | Free |
| Dev workflow | Claude Code | AI-assisted scaffolding, debugging, testing | Free |

> **Why OpenAI for embeddings?** Anthropic does not offer an embeddings API. The RAG layer therefore uses OpenAI's `text-embedding-3-small` (1536-dim) for vectors, while Claude handles all *reasoning* (anomaly narration + the NL-SQL agent). Two different providers, two different jobs.
>
> **Docker's reduced role.** Because Kafka and Spark no longer run locally, Docker is optional — used only if you want to containerize the local producer or the Streamlit app. It is no longer core infrastructure.

---

## Where Everything Runs

The single most important architectural fact: **Spark runs inside Databricks, not on your laptop, and Databricks Free Edition is serverless-only.** Serverless cloud compute cannot reach a Kafka broker on `localhost`, so Kafka moved to Confluent Cloud. Only the tiny producer stays local.

| Component | Runs where | Why |
|---|---|---|
| Alpaca producer | **Local (laptop)** | A small Python WebSocket client; publishes to cloud Kafka. Cheap to keep local. |
| Kafka | **Confluent Cloud** | Databricks serverless must be able to reach the broker over the internet — `localhost` is invisible to the cloud. |
| Spark Structured Streaming | **Inside Databricks (serverless)** | Databricks *is* a managed Spark platform. Free Edition gives serverless compute; there is no custom cluster to `spark-submit` to from outside. |
| Delta Lake (bronze/silver/gold) | **Inside Databricks** | Managed by the same serverless jobs that run Spark. |
| Databricks Workflows | **Inside Databricks** | Orchestrates gold aggregation, the Snowflake sink, dbt, embeddings, and quality checks. |
| Snowflake, dbt, Pinecone | **Cloud** | Serving + marts + vectors. |
| LangChain agent, Streamlit, MCP server, Tableau | **Local** | These are clients that connect out to Snowflake/Pinecone. |

### Databricks Free Edition — what it is and its limits

Databricks **Community Edition was retired in 2025** and replaced by **Free Edition**, which is what this project targets. Unlike Community Edition, Free Edition **supports Jobs/Workflows and scheduled runs** — which is why the orchestration in this project is actually buildable for free. Key limits to design around:

- **Serverless-only** — no custom clusters; Databricks manages compute. (This is *why* Kafka is in Confluent Cloud.)
- **Per-account quotas** and a **max of 5 concurrent job tasks.** Exceed the compute quota and the workspace's compute is suspended for the rest of the day (in extreme cases, the month). Fine for a learning/demo project; just don't run it carelessly 24/7.
- **No account-level console/APIs.** Workspace-level tokens for Jobs are expected to work; **Terraform support on Free Edition is unverified** — see [Infrastructure as Code](#infrastructure-as-code).

---

## Cost & Free-Tier Strategy

Everything is free-tier or trial **except two pay-as-you-go AI keys** (Claude API and OpenAI), which need a small prepaid balance.

### Cost to build (the 6-week project, trials active)

| Service | Cost | Why |
|---|---|---|
| Alpaca, Confluent, Databricks, Pinecone, dbt, GE, LangChain, Streamlit, Tableau, Terraform, GitHub Actions | **$0** | Free tiers cover the entire build |
| Snowflake | **$0** | $400 / 30-day trial — provisioned in Week 4, won't run out |
| Claude API | **~$5–15** | Anomaly narrations + agent reasoning |
| OpenAI (embeddings) | **~$1** | ~$0.02 per million tokens — negligible |
| **Total out of pocket** | **≈ $6–16** | Essentially just the two AI keys |

### Cost to keep it running after trials expire

| Service | Monthly | Notes |
|---|---|---|
| Databricks Free Edition | **$0** | Stays free — quota-limited, not trial-limited |
| Confluent Cloud | **~$0–5** | Free tier likely still covers this volume |
| Snowflake | **~$30–90** | The only meaningful recurring cost; driven entirely by warehouse awake-hours |
| Claude API | **~$5–20** | If the narrator keeps running |
| Pinecone / OpenAI | **~$0–1** | Negligible |
| **Total** | **≈ $35–115/mo** | Near **$0** if you only power it on to demo |

### Minimizing Snowflake cost (the only real cost lever)

Snowflake bills for **warehouse awake-time**; storage here is negligible. Billing is per-second **with a 60-second minimum each time a warehouse wakes**. The controls, all baked into `snowflake.tf`:

1. **X-Small warehouse** (1 credit/hr) — never larger; this volume never needs it.
2. **`AUTO_SUSPEND = 60` + `AUTO_RESUME = TRUE`** — sleep after 60s idle, wake automatically on the next query.
3. **Micro-batch the sink** — write to Snowflake every **5 minutes when idle** (not every 60s), so the warehouse gets real idle gaps and actually suspends. Drop to 60s **only while demoing**.
4. **Tableau extract, not live** — a live 60s-refresh connection keeps the warehouse permanently awake. Use a cached extract day-to-day; switch to live only during a demo.
5. **Resource Monitor with a hard cap** — auto-suspends the warehouse at a credit ceiling so a runaway job can't produce a surprise bill.
6. **Power down when idle** — suspended warehouse + tiny storage ≈ $0.

| Mode | Warehouse awake | Credits/day | ~$/day |
|---|---|---|---|
| Naive (all every 60s, Tableau live) | ~continuous 6.5h | ~6.5 | ~$13–20 |
| Optimized (5-min batch, extract, auto-suspend) | ~1–2h effective | ~1–2 | ~$3–6 |
| Dev / demo-only (on when working) | minutes | fractional | ~$0 |

---

## Real-Time vs. Serving Freshness

A precise statement of what "real-time" means here, because the two halves of the pipeline have different latency characteristics **by design**.

**The streaming core is real-time.** `Alpaca → Confluent Kafka → Spark Structured Streaming → Delta` processes each trade the moment it happens. VWAP, volatility, z-score, and anomaly flags are computed continuously in streaming windows. This never changes.

**The serving layer is a tunable micro-batch.** The copy from gold Delta into Snowflake — the last hop, where Tableau and the agent read from — runs on a cadence you set:

| Sink cadence | Feels like | Snowflake cost | When to use |
|---|---|---|---|
| **60 seconds** | Live dashboard | Higher (warehouse never sleeps) | While demoing / interviewing |
| **5 minutes** | Near-real-time | Much lower | Default background running |
| On-demand | Batch | ~$0 | Development |

The anomaly is *detected* in real time regardless; the cadence only controls how quickly that already-computed result appears in the warehouse. Same code, one config value — flip it up for demos, down to save credits.

**Accurate description of the system:** *"real-time stream processing with a micro-batch serving layer and tunable warehouse freshness."* This is how most production "real-time" analytics platforms actually work — almost none write to the warehouse on every event.

---

## Project Structure

```
market-pulse/
│
├── docker-compose.yml                      # OPTIONAL — only if containerizing producer/Streamlit
├── requirements.txt
├── .env                                    # Never committed
├── .gitignore
├── README.md
│
├── terraform/
│   ├── snowflake.tf                        # DB, schema, tables, warehouse, roles, resource monitor
│   ├── databricks.tf                       # Workflows + Delta paths (Free Edition Terraform support TBD)
│   └── variables.tf
│
├── .github/
│   └── workflows/
│       ├── ci.yml                          # Tests + lint + terraform validate on push
│       ├── market_open.yml                 # Start Databricks cluster 9:20am ET weekdays
│       └── market_close.yml                # Shut down cluster 4:05pm ET weekdays
│
├── producer/                               # RUNS LOCALLY
│   └── alpaca_producer.py                  # WebSocket → validate → publish to Confluent Cloud, reconnect, dead letter
│
├── streaming/                              # RUNS INSIDE DATABRICKS (serverless jobs/notebooks)
│   ├── stream_processor.py                 # Spark session, Confluent Kafka reader, Delta Lake writer
│   ├── transformations.sql                 # VWAP, volatility, z-score, anomaly flag
│   ├── gold_aggregator.py                  # Delta Lake merge — silver → gold upsert
│   └── snowflake_sink.py                   # Micro-batch — gold Delta → Snowflake (60s demo / 5min idle)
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
│   ├── embedding_pipeline.py               # NL summaries → OpenAI embeddings → Pinecone upsert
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

GitHub Actions triggers `market_open.yml` via cron. Because Databricks Free Edition is **serverless, there is no cluster to boot** — instead the workflow starts the **Databricks streaming job** (and the scheduled Workflows) for the session, and serverless compute spins up on demand. On your laptop you start the producer and the MCP server; the MCP server connects to Snowflake and makes your pipeline data available in Claude Desktop. (Kafka and Spark are already running in the cloud — no local `docker-compose` needed for them.)

**9:20am ET — producer connects**

Your local Python producer opens a WebSocket connection to Alpaca and subscribes to trade events for the watchlist: AAPL, NVDA, TSLA, MSFT, AMZN, META, GOOGL, AMD, NFLX, JPM, PYPL, COIN. The connection is persistent — Alpaca pushes every IEX trade event the moment it happens without polling.

**9:30am ET — markets open, ticks start flowing**

The moment NVDA trades on IEX, Alpaca pushes this to your producer instantly (the free feed sees IEX executions — see [Data Source & Market Structure](#data-source--market-structure)):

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

The producer normalizes field names, validates the event — is price a positive finite number, is size a positive integer, is the symbol in your watchlist, is the timestamp within the last 30 seconds. Valid events get serialized to JSON and published to the **Confluent Cloud** Kafka topic `market-ticks` on the NVDA partition. Invalid events go to `market-ticks-failed` and never enter the pipeline.

**Continuously — Spark processes the stream (inside Databricks)**

Spark Structured Streaming, running as a **serverless job inside Databricks**, reads from the Confluent `market-ticks` topic in micro-batches every few seconds. Your `transformations.sql` runs on every batch:

For each symbol, Spark groups ticks into one-minute tumbling windows with a ten-second watermark for late data. Within each window it computes VWAP as the sum of price times size divided by total size — weighting each price by how many shares traded at that price. It computes rolling standard deviation of individual trade prices within the window as a volatility measure. Across the last ten windows it computes rolling mean and rolling standard deviation of VWAP for each symbol. The z-score tells you how many standard deviations the current window's VWAP is from that rolling baseline. If the absolute z-score exceeds 2.0, the window is flagged as anomalous. The same computation runs over five-minute windows for a smoother signal.

Results flow into Delta Lake on Databricks in three layers. Raw ticks land in bronze `raw_ticks` exactly as received — permanent historical record, nothing changed. Computed window results land in silver `vwap_windows` — one row per symbol per minute with every computed metric. The gold aggregator runs a Delta Lake merge upsert — for each symbol it takes the latest silver row and merges it into gold `market_summary`, keeping exactly one current-state row per symbol always reflecting the most recent completed window.

Great Expectations runs quality checks at every layer. At bronze: schema enforcement — Delta Lake rejects any event that doesn't match the expected schema. At silver: VWAP sanity checks, minimum trade count per window, null value checks, z-score finite value check. All results write to `DATA_QUALITY_LOG` in Snowflake.

**Every 5 minutes (idle) / 60 seconds (demo) — Snowflake sink**

Databricks Workflows triggers `snowflake_sink.py`. It reads the gold `market_summary` Delta Lake table and upserts into Snowflake's `MARKET_SUMMARY` table — one row per symbol, always current. The silver history syncs to `VWAP_WINDOWS`. This cadence is the **tunable serving-freshness dial** — 5 minutes by default so the Snowflake warehouse gets idle gaps and auto-suspends (cost control), dropped to 60 seconds while actively demoing (live-feeling dashboard). See [Real-Time vs. Serving Freshness](#real-time-vs-serving-freshness).

**On the same cadence — anomaly narrator**

Databricks Workflows triggers `anomaly_narrator.py`. It queries Snowflake for any symbol where `anomaly_count_1h > 0`. For each flagged symbol it pulls the VWAP trend, volume context, and z-score from `VWAP_WINDOWS`, builds a structured context payload, sends it to the Claude API, gets back a two-to-three sentence plain English narration, and writes it back to the `claude_narration` column in `MARKET_SUMMARY`. On the next Tableau refresh that narration appears as a text card on the dashboard.

**On schedule — dbt runs**

After the Snowflake sink completes, Databricks Workflows triggers the dbt job. dbt reads the raw Snowflake tables and produces four analytical mart tables:

`mart_daily_performance` — aggregates `VWAP_WINDOWS` by symbol by day. Daily high, low, average VWAP, total volume, anomaly count. Pre-computed so Tableau and the agent never have to aggregate millions of raw window rows at query time.

`mart_weekly_anomaly_trends` — anomaly count per symbol per week with week-over-week trend direction. Tells you if a symbol is becoming more or less statistically volatile over time.

`mart_symbol_correlations` — VWAP correlation coefficients between every symbol pair. Computed by joining `VWAP_WINDOWS` to itself on aligned time windows and running a correlation function. Something the LangChain agent genuinely could not compute reliably on the fly.

`mart_data_quality_scorecard` — daily rollup of `DATA_QUALITY_LOG` into a clean quality health summary. Daily pass rate per layer, total failures, symbols affected.

**Every 5 minutes — embedding pipeline**

`embedding_pipeline.py` checks which anomaly narrations and VWAP window summaries were written since the last run. It converts each to natural language text — narrations are already text, window summaries get converted to a sentence like "NVDA traded 450,000 shares at a VWAP of $891.42 in the 2:14pm window, 3.2 standard deviations above its recent baseline, flagged as anomalous." Each text chunk gets embedded using **OpenAI's `text-embedding-3-small`** (Anthropic has no embeddings API) and upserted into Pinecone with metadata: symbol, timestamp, z_score, window_size, is_anomaly, session_date.

**Tableau dashboard**

Tableau connects to Snowflake. **Day-to-day it uses a cached extract** (zero warehouse load); **during a live demo you switch to a live connection with ~60-second refresh.** It queries the dbt mart tables for summary views — no heavy aggregations at query time, dbt already computed everything. The anomaly event table reads from raw `VWAP_WINDOWS`. The Claude narration card reads from `MARKET_SUMMARY`. Four sheets: price and VWAP line chart, volume bar chart, anomaly event table, Claude narration card.

**On demand — LangChain agent**

When you or a business analyst opens the Streamlit chat interface and types a question, it goes to the LangChain ReAct agent. The agent calls `get_schema` to read all Snowflake table definitions — raw tables and dbt mart tables. It reasons about what the question needs, decides which tables and tools are relevant, calls `validate_query` to verify its SQL before execution, calls `run_query` to execute against Snowflake. For questions requiring similarity search — "find past events similar to what NVDA is doing right now" — it calls `semantic_search` against Pinecone instead. It loops through as many steps as needed, synthesizes all results, and returns a plain English answer with reasoning steps visible in an expandable panel. It can answer any question answerable from the data.

**On demand — you via Claude Desktop**

Your MCP server is running and connected to Claude Desktop. You type naturally: "what's happening in the market right now?" Claude calls your MCP server's `market/summary` resource, reads the live `MARKET_SUMMARY` data from Snowflake, and answers directly. No Streamlit, no SQL, no switching tools — just Claude Desktop with live eyes into your pipeline.

**4:05pm ET — automated shutdown**

Markets close. GitHub Actions triggers `market_close.yml`, which **stops the Databricks streaming job** (serverless compute spins down when the job ends — there is no cluster to terminate) so it stops consuming your Free Edition compute quota. You stop the local producer. Snowflake's warehouse auto-suspends after 60 seconds idle. All data from the day persists in Snowflake and Databricks for historical querying.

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
**Warehouse:** `MARKET_PULSE_WH` — X-Small (1 credit/hr), `AUTO_SUSPEND = 60`, `AUTO_RESUME = TRUE`
**Resource Monitor:** `market_pulse_monitor` — credit cap that notifies at 75% and **suspends the warehouse at 100%** so a runaway job can never produce a surprise bill

All warehouse cost controls are provisioned in `snowflake.tf` — cost management as code, not an afterthought. See [Minimizing Snowflake cost](#minimizing-snowflake-cost-the-only-real-cost-lever).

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

> **Important streaming caveat.** Spark **Structured Streaming does not support ordered analytic window functions** (`... OVER (PARTITION BY symbol ORDER BY window_start ROWS BETWEEN 9 PRECEDING ...)`) directly on a streaming DataFrame. So this z-score step is **not** part of the streaming query. It runs as a **second, batch pass over the silver `vwap_windows` table** (a scheduled Databricks job): the streaming query produces the per-window VWAP rows, and the batch pass computes the rolling mean / std / z-score / `is_anomaly` across the last 10 windows per symbol. This two-stage design (real-time windowed VWAP → batch rolling statistics) is the correct pattern and is the crux of Week 3.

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
streaming_job_start (9:20am ET weekdays via GitHub Actions)
      │   (serverless — starts the job; no cluster to boot)
      ▼
stream_processor (continuous — Confluent Kafka → bronze/silver Delta)
      │
      ▼
zscore_batch + gold_aggregator (every 60s — rolling stats, silver → gold merge)
      │
      ▼
snowflake_sink (5min idle / 60s demo, depends on gold_aggregator)
      │
      ├──► anomaly_narrator (same cadence as sink)
      │
      ├──► dbt_run (after sink, on schedule)
      │         └──► embedding_pipeline (every 5min, after dbt)
      │
      └──► quality_checks (every hour)

streaming_job_stop (4:05pm ET weekdays via GitHub Actions)
```

All jobs configured with 2 automatic retries and email alert on final failure. Note the **z-score batch pass** as its own step — the rolling-statistics computation that cannot run inside the streaming query (see [Transformations](#transformations)). Free Edition allows a **max of 5 concurrent job tasks**, so schedules are staggered rather than all firing at once.

---

## Infrastructure as Code

Cloud infrastructure defined in Terraform and version-controlled in `terraform/`.

### `terraform/snowflake.tf` (primary — fully Terraform-managed)
- Database `MARKET_PULSE` and schema `ANALYTICS`
- Warehouse `MARKET_PULSE_WH` (X-Small, `AUTO_SUSPEND = 60`, `AUTO_RESUME = TRUE`)
- **Resource monitor** `market_pulse_monitor` (credit cap → notify at 75%, suspend at 100%)
- All raw tables and mart table definitions
- Read-only role for Tableau, read-write role for sink job

### `terraform/databricks.tf` (best-effort — verify Free Edition support)
- Databricks Workflow job definitions and schedules (streaming job, z-score batch, gold aggregator, sink, narrator, dbt, embeddings, quality checks)
- Job dependency configuration
- **No cluster block** — Free Edition is serverless; there is no custom cluster to define.

> **Terraform on Databricks Free Edition is unverified.** The Databricks Terraform provider authenticates with a workspace token, but Free Edition disables account-level APIs and may restrict what the provider can manage. **Plan:** attempt Terraform for the Databricks jobs in Phase 1; if the provider is blocked on Free Edition, fall back to defining Workflows in the Databricks UI / CLI and keep Terraform authoritative for Snowflake only. This will be confirmed live before writing `databricks.tf`.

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
Uses the Databricks CLI/API to **start the streaming job** (and enable the scheduled Workflows) before market open. Serverless — there is no cluster to boot; the job starts and compute spins up on demand. Triggered by GitHub's servers — no local machine needed. Applies to the **equity** feed, which only trades during market hours.

### `market_close.yml` — cron: `05 21 * * 1-5` (4:05pm ET Mon-Fri)
Uses the Databricks CLI/API to **stop the streaming job** so it stops consuming Free Edition compute quota. Snowflake warehouse auto-suspends on its own after 60 seconds idle.

All API keys (Alpaca, Anthropic, OpenAI, Snowflake, Confluent, Databricks, Pinecone) stored in GitHub Secrets. Never in the codebase.

---

## AI Components

### Anomaly Narrator (`ai_agent/anomaly_narrator.py`)

A live pipeline component running inside Databricks Workflows on the sink cadence (60s while demoing / 5min idle). Not a dev tool — an embedded AI component.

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
- Embedding model: **OpenAI `text-embedding-3-small`** (reasoning stays with Claude; only vectors come from OpenAI)
- Dimensions: 1536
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

**Claude Narration Card** — the `claude_narration` column from `MARKET_SUMMARY` as a text feed per symbol. Refreshes with the dashboard (live ~60s during a demo; on extract refresh otherwise).

---

## Build Phases

The project is built in **seven phases (0–6)**, each mapping to a week in the [Build Timeline](#build-timeline). This is the spine of the work — each phase is completed, understood, and verified before the next begins. Phases build strictly on each other: you cannot stream (Phase 3) before data is arriving in Kafka (Phase 2), and you cannot serve or narrate (Phases 4–5) before the medallion layers exist (Phase 3).

| Phase | Focus | Week | Key deliverables | Core concepts learned |
|---|---|---|---|---|
| **0** | **Scaffolding** | 1 | Directory structure, placeholder files, all accounts created (Alpaca, Confluent, Databricks Free Edition, Snowflake, Pinecone, Anthropic, OpenAI) | Project layout, the full stack at a glance |
| **1** | **Infrastructure & IaC** | 1 | `terraform/snowflake.tf` (warehouse + auto-suspend + resource monitor + tables/roles), Confluent Cloud cluster + `market-ticks`/`market-ticks-failed` topics, Databricks Free Edition workspace, `.github/workflows/` (CI + market open/close) | Terraform/HCL, managed Kafka setup, Kafka concepts (topics, partitions, offsets), Snowflake cost controls, CI/CD |
| **2** | **Ingestion** | 2 | `producer/alpaca_producer.py` (WebSocket → validate → publish to Confluent, reconnect, dead letter), `tests/test_producer.py` | WebSockets, event validation, dead-letter routing, publishing to Kafka |
| **3** | **Streaming + Delta Lake** *(hardest)* | 3 | `streaming/stream_processor.py` (in Databricks), `streaming/transformations.sql` (streaming VWAP + **batch z-score pass**), `streaming/gold_aggregator.py`, bronze/silver/gold Delta tables | Spark Structured Streaming, tumbling windows, watermarking, why ordered window functions need a batch pass, Delta Lake medallion + merge upsert |
| **4** | **Warehouse + dbt + Orchestration + Quality** | 4 | `streaming/snowflake_sink.py`, `dbt/` staging + 4 marts, Databricks Workflows (dependency graph), Great Expectations suite → `DATA_QUALITY_LOG` | Micro-batch serving, dbt models/materialization, job orchestration + dependencies, data quality gates |
| **5** | **AI Components** | 5 | `ai_agent/anomaly_narrator.py`, `ai_agent/tools.py`, `ai_agent/nl_sql_agent.py`, `dashboard/chat_app.py` (Streamlit), `mcp/market_pulse_server.py` | Claude API prompt engineering, LangChain ReAct agent, tool design, MCP protocol |
| **6** | **Vector/RAG + Tableau + Tests + Polish** | 6 | `vector/embedding_pipeline.py`, `vector/vector_tools.py`, Tableau dashboard (4 sheets), full test suite, demo | Embeddings (OpenAI), Pinecone, RAG design, BI dashboarding, end-to-end testing |

> **Phase-by-phase working agreement.** For each phase: (1) concepts explained first, (2) code shown and walked through in chat, (3) your questions answered until it fully makes sense, (4) only then written to files. Nothing gets built that you don't understand.

**Current status: pre-Phase 0** — planning complete, ready to begin scaffolding.

*(Note: the phase numbers used in [AI-Driven Development](#ai-driven-development) match this table. Data quality is Phase 4; the automated test loop is Phase 6.)*

---

## Build Timeline

6 weeks at 4-6 hours per day. Hardest week is Week 3 (Spark Structured Streaming). Each week corresponds to a phase in [Build Phases](#build-phases).

### Week 1 — Infrastructure & Environment

| Day | Task |
|---|---|
| 1 | Install Claude Code (Docker optional). Set up **Databricks Free Edition**, Snowflake trial, Alpaca free account, **Confluent Cloud** account. Create GitHub repo. |
| 2 | Write `terraform/snowflake.tf` — DB, schema, warehouse (auto-suspend + resource monitor), tables, roles. `terraform plan`, understand output, `terraform apply`. Verify in Snowflake UI. |
| 3 | Provision **Confluent Cloud** Kafka cluster + `market-ticks` / `market-ticks-failed` topics. Attempt `terraform/databricks.tf` for Workflows; if Free Edition blocks the provider, configure jobs via UI/CLI. Understand Kafka concepts: topics, partitions, offsets, consumer groups. |
| 4 | Stand up the **Databricks Free Edition** workspace; confirm serverless compute and Jobs/Workflows are available. Connect a Databricks notebook to the Confluent cluster (test read). |
| 5 | GitHub Actions — ci.yml, market_open.yml, market_close.yml (start/stop the Databricks streaming job). Configure GitHub Secrets. |
| 6 | Reading day — no coding. Study Kafka fundamentals, Spark Structured Streaming concepts (incl. why ordered window functions don't work on streams), Delta Lake medallion architecture. |

### Week 2 — Data Ingestion & Kafka

| Day | Task |
|---|---|
| 1 | Write `alpaca_producer.py` — WebSocket connection, subscribe to symbols. Print raw ticks to terminal first. |
| 2 | Add publishing to **Confluent Cloud** Kafka. Write a simple consumer that reads from `market-ticks` and prints events. Watch live ticks (best at the 9:30am open) — this is the streaming click moment. |
| 3 | Add reconnection logic, dead letter routing, field validation. Write `test_producer.py`. |
| 4 | Run the producer for a full hour. Study the data — volume, price ranges, tick frequency per symbol. |
| 5 | Reading day — Spark Structured Streaming documentation. Batch vs streaming DataFrames, watermarks, checkpointing. |
| 6 | Buffer. Review all producer code. Explain every line without notes. |

### Week 3 — Spark Structured Streaming + Delta Lake (hardest week)

All Spark here runs **inside Databricks** (serverless), reading from Confluent Cloud — not on your laptop.

| Day | Task |
|---|---|
| 1 | Write `stream_processor.py` as a Databricks job. Read from Confluent Kafka → write raw events to bronze. Verify bronze table in Databricks UI. |
| 2 | Write VWAP formula in `transformations.sql` for 1-minute window only (streaming windowed aggregation). Verify with unit tests before adding anything else. |
| 3 | Add 5-minute window. Then write the **z-score batch pass** as a separate job over silver (rolling mean/std over last 10 windows) — because streaming can't do ordered window functions. Understand every line. |
| 4 | Add `is_anomaly` flag, watermarking on the streaming side, wire into silver table. Verify computed values. |
| 5 | Write `gold_aggregator.py`. Delta Lake merge upsert silver → gold. Understand why merge instead of append. |
| 6 | Buffer and debugging. Stabilize full bronze → silver → gold flow running for several continuous hours. |

### Week 4 — Snowflake + dbt + Databricks Workflows + Data Quality

| Day | Task |
|---|---|
| 1 | Write `snowflake_sink.py`. Read gold Delta Lake → upsert Snowflake. Verify live row updates in Snowflake UI. |
| 2 | Set up dbt project. Write staging models and first mart — `mart_daily_performance`. Run `dbt run`, verify output in Snowflake. |
| 3 | Write remaining dbt marts — weekly trends, symbol correlations, quality scorecard. |
| 4 | Configure Databricks Workflows — all job definitions, schedules, dependency graph, serverless job start/stop (no cluster lifecycle on Free Edition). |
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

- Python 3.11+
- Docker Desktop — *optional*, only if containerizing the local producer/Streamlit
- Terraform CLI → [terraform.io](https://www.terraform.io/downloads)
- Node.js (for Claude Code: `npm install -g @anthropic/claude-code`)
- Free Alpaca account → [alpaca.markets](https://alpaca.markets)
- **Confluent Cloud account** (managed Kafka, free tier) → [confluent.io](https://www.confluent.io/confluent-cloud/)
- **Databricks Free Edition** (replaces the retired Community Edition) → [databricks.com/learn/free-edition](https://www.databricks.com/learn/free-edition)
- Snowflake free trial → [snowflake.com/free-trial](https://www.snowflake.com/free-trial)
- Pinecone free account → [pinecone.io](https://www.pinecone.io)
- **Anthropic API key** (small prepaid balance) → [console.anthropic.com](https://console.anthropic.com)
- **OpenAI API key** (embeddings only, small prepaid balance) → [platform.openai.com](https://platform.openai.com)
- Tableau Desktop (free with `.edu` email) → [tableau.com/academic](https://www.tableau.com/academic/students)
- Claude Desktop → [claude.ai/download](https://claude.ai/download)

### Environment Variables

Create `.env` in project root — **never commit this file**:

```bash
# Alpaca
ALPACA_API_KEY=your_alpaca_key
ALPACA_API_SECRET=your_alpaca_secret

# Anthropic (reasoning: narrator + agent)
ANTHROPIC_API_KEY=your_claude_api_key

# OpenAI (embeddings only)
OPENAI_API_KEY=your_openai_key

# Databricks (Free Edition)
DATABRICKS_HOST=https://your-workspace.cloud.databricks.com
DATABRICKS_TOKEN=your_databricks_workspace_token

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

# Confluent Cloud (managed Kafka) — reachable by both the local producer and Databricks
KAFKA_BOOTSTRAP_SERVERS=your-cluster.region.provider.confluent.cloud:9092
KAFKA_API_KEY=your_confluent_api_key
KAFKA_API_SECRET=your_confluent_api_secret
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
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

Kafka (Confluent Cloud) and Spark (inside Databricks) run in the cloud — you do **not** start them locally. Locally you only run the producer, the MCP server, and the Streamlit app.

### Daily startup

```bash
# 1. (First run only) Initialize Delta Lake tables — runs as a Databricks job
#    Triggered once via the Databricks CLI, not from your laptop's Spark.

# 2. Start the Databricks streaming job + scheduled Workflows
#    Automated by market_open.yml (9:20am ET), or manually:
databricks jobs run-now --job-id <stream_processor_job_id>

# 3. Start the local Alpaca producer (publishes to Confluent Cloud)
python producer/alpaca_producer.py

# 4. Start MCP server (for Claude Desktop)
python mcp/market_pulse_server.py

# 5. Start Streamlit agent chat interface
streamlit run dashboard/chat_app.py
```

Databricks Workflows handles everything in the cloud: the stream processor, z-score batch pass, gold aggregator, Snowflake sink, anomaly narrator, dbt runs, embedding pipeline, and quality checks.

### Daily shutdown

```bash
# Stop the local producer (Ctrl-C)
# Databricks streaming job stops at 4:05pm ET via market_close.yml (frees compute quota)
# Snowflake warehouse auto-suspends after 60 seconds idle
```

### Connect Tableau

Tableau Desktop → Connect → Snowflake → authenticate → select `MARKET_PULSE` database → `ANALYTICS` schema.
- **Day-to-day:** create an **Extract** (cached — zero warehouse cost).
- **During a live demo:** switch to a **Live** connection with ~60-second refresh, then switch back.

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
claude "scaffold a real-time market data pipeline called market-pulse. Producer runs
locally publishing to Confluent Cloud (managed Kafka); Spark Structured Streaming runs
inside Databricks Free Edition (serverless) writing a Delta Lake medallion lakehouse;
Snowflake is the serving layer; dbt builds analytical marts; plus a LangChain NL-SQL
agent, a Pinecone vector database (OpenAI embeddings), and an MCP server. Create the
full directory structure, an optional docker-compose.yml for the local producer/Streamlit,
terraform/ with placeholder .tf files, .github/workflows/, dbt/ project structure,
vector/ and mcp/ directories, and empty placeholder Python files for each component."
```

### Phase 1 — Terraform HCL

```
claude "write Terraform HCL for databricks.tf targeting Databricks Free Edition
(serverless — no cluster block). Define Databricks Workflows jobs for: stream_processor,
zscore_batch, gold_aggregator, snowflake_sink, anomaly_narrator, dbt_run,
embedding_pipeline, and quality_checks — each with appropriate schedules and dependency
ordering, staggered to stay within the 5-concurrent-task limit. If the Terraform provider
cannot manage jobs on Free Edition, output the equivalent Databricks CLI/UI job definitions."
```

```
claude "write Terraform HCL for snowflake.tf that defines database MARKET_PULSE,
schema ANALYTICS, X-Small warehouse with AUTO_SUSPEND=60 and AUTO_RESUME=TRUE, a
resource monitor market_pulse_monitor (credit cap, notify at 75%, suspend at 100%,
attached to the warehouse), raw tables MARKET_SUMMARY and VWAP_WINDOWS and
DATA_QUALITY_LOG, and placeholder mart tables for dbt output — with read-only role for
Tableau and read-write role for the sink job"
```

### Phase 1 — GitHub Actions workflows

```
claude "write three GitHub Actions workflows: ci.yml that runs pytest, SQL linting,
dbt compile, and terraform validate on every push to main; market_open.yml with
cron for 9:20am ET Monday-Friday starting the Databricks streaming job via the
Databricks CLI (serverless — no cluster to boot); and market_close.yml for 4:05pm ET
stopping the streaming job. Use GitHub Secrets."
```

### Phase 3 — Spark SQL transformations

```
claude "write Spark SQL for a Databricks job that reads from a Confluent Cloud Kafka
stream of stock trade events with fields symbol, price, size, timestamp. Compute VWAP
over 1-minute and 5-minute tumbling windows with a 10-second watermark (streaming).
Then, as a SEPARATE batch pass over the silver vwap_windows table, compute a 10-window
rolling mean and std of VWAP and a boolean is_anomaly flag when the z-score exceeds 2
standard deviations — because Structured Streaming does not support ordered analytic
window functions. Handle the zero-standard-deviation edge case with NULLIF."
```

Generated initial `transformations.sql`. Validated VWAP formula manually. Refined watermark value independently. **Split the z-score into a batch pass** after confirming streaming cannot run ordered `OVER` windows.

### Phase 4 — dbt models

```
claude "write dbt SQL models for four marts: mart_daily_performance aggregating
VWAP_WINDOWS by symbol and day, mart_weekly_anomaly_trends with week-over-week
change using LAG, mart_symbol_correlations using a self-join on VWAP_WINDOWS with
the Snowflake CORR function, and mart_data_quality_scorecard rolling up
DATA_QUALITY_LOG by day and layer"
```

Reviewed all SQL logic independently before running.

### Phase 4 — Great Expectations suite

```
claude "set up Great Expectations for data quality checks across three layers of a
streaming pipeline. Bronze: non-null fields, price range, size positive. Silver: VWAP
within day range, trade_count >= 5, z_score finite. Write the expectation suite and a
runner that writes pass/fail results to a Snowflake table DATA_QUALITY_LOG."
```

### Phase 5 — LangChain tool definitions

```
claude "write LangChain tool definitions using the @tool decorator for five tools:
get_schema, validate_query, run_query, get_data_quality_summary, and semantic_search.
Each needs a clear plain English description that helps Claude decide when to call it
versus the others."
```

Generated `ai_agent/tools.py`. **Rewrote all five tool descriptions manually.**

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

### Phase 6 — Automated test loop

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

> Built a real-time financial intelligence platform ingesting live market data via Alpaca WebSocket into Confluent Cloud (managed Apache Kafka), processing tick-level trade events through Spark Structured Streaming on Databricks with Spark SQL to compute VWAP, rolling volatility, and z-score anomaly detection across 1-minute and 5-minute tumbling windows.

> Architected a Delta Lake medallion lakehouse on Databricks (serverless) with bronze, silver, and gold layers implementing ACID transactions and schema enforcement, syncing aggregated gold state into Snowflake on a tunable micro-batch (60s–5min) serving layer — with Snowflake cost controlled via aggressive auto-suspend and a credit-capped resource monitor, Snowflake infrastructure version-controlled via Terraform, and Databricks Workflows orchestrating all job dependencies.

> Built dbt analytical mart models on Snowflake — daily performance, weekly anomaly trends, symbol VWAP correlations, and data quality scorecards — pre-computing heavy aggregations to reduce query complexity for downstream Tableau dashboards and the LangChain agent.

> Built a LangChain ReAct agent powered by Claude that enables natural language querying across all Snowflake tables and dbt marts — autonomously reasoning across multiple queries, validating generated SQL against live schema, calling Pinecone for semantic similarity search, and synthesizing plain English answers with analyst-grade multi-step reasoning.

> Built an end-to-end RAG pipeline embedding Claude anomaly narrations and VWAP window summaries into Pinecone with deliberate chunking strategy, metadata tagging for filtered retrieval, and incremental upsert tracking — enabling semantic search over historical market events as a hybrid retrieval layer alongside SQL.

> Built an MCP server exposing live Snowflake market data through Anthropic's Model Context Protocol, enabling direct natural language access to real-time pipeline data through Claude Desktop — and embedded Claude API as a live pipeline component generating anomaly narrations written back to Snowflake on each micro-batch cycle.

> Implemented end-to-end data quality validation using Great Expectations across all three medallion layers with dead letter routing at ingestion, schema enforcement at bronze, and computed value sanity checks at silver — results written to a queryable Snowflake quality log surfaced in Tableau and accessible to the LangChain agent.

> Developed using Claude Code as the primary AI-assisted engineering workflow — scaffolding the full project structure, generating Terraform HCL for Databricks and Snowflake, writing LangChain and dbt boilerplate, and running automated test-fix-rerun loops — while independently owning all financial logic, agent tool design, RAG architecture decisions, and prompt engineering.

