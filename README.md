# OriginChainDB Hybrid GraphRAG Copilot

**4 Databases Replaced by 1 Unified Engine** — Reference TypeScript & Next.js 15 application showing how a single **[OriginChainDB](https://originchaindb.com/docs/)** database (`OC_URL` + `OC_TOKEN`) replaces **PostgreSQL + Elasticsearch + Vector DB + Neo4j + Kafka/Debezium CDC glue** in one unified architecture.

[![CI](https://github.com/originchaindb/hybrid-graphrag-copilot/actions/workflows/ci.yml/badge.svg)](https://github.com/originchaindb/hybrid-graphrag-copilot/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-cyan.svg)](LICENSE)
[![Live Playground](https://img.shields.io/badge/OriginChainDB-Live_Playground-4f46e5)](https://originchaindb.com/playground/)

---

## Why This Architecture Exists

Production AI copilots and incident-response agents rarely succeed with vector similarity alone:

1. **Vector-only search misses exact error codes** (`ERR_RAFT_QUORUM_429`, `PG_LOCK_TIMEOUT`) and drops results when post-filtering narrow tenant/domain scopes.
2. **BM25 search misses semantic paraphrases** (*"checkout mutations stalling on disk journal flush"*).
3. **Neither text nor vector search knows transactional customer SLAs** (active incident status, contractual response targets, compliance regimes) **or multi-hop causal topology** (which upstream storage or lock service 3 hops away actually triggered the outage).

Building this on a traditional stack forces teams to stitch together **four separate databases** plus Change Data Capture synchronization pipelines:

```mermaid
flowchart TB
  subgraph Legacy["Legacy Stack: 4 Stitched Databases + Sync Glue"]
    direction LR
    App1["AI Copilot App"] --> PG["PostgreSQL\n(SLAs & Incidents)"]
    App1 --> ES["Elasticsearch\n(BM25 & Aggs)"]
    App1 --> VEC["Vector DB\n(HNSW Embeddings)"]
    App1 --> NEO["Neo4j\n(Cypher Dependency Graph)"]
    PG -. "Debezium + Kafka\nEventual Consistency Drift" .-> ES
    PG -. "Async Worker Lag" .-> VEC
    PG -. "Custom ETL Sync" .-> NEO
  end

  subgraph Unified["Unified Stack: 1 OriginChainDB Instance (OC_URL + OC_TOKEN)"]
    direction LR
    App2["Hybrid GraphRAG Copilot"] --> OC["OriginChainDB Unified Engine\n/sql  ·  /es/*  ·  /vector/*  ·  /cypher  ·  /cdc/*\nShared WAL · Single Bearer Token · Unified RBAC"]
  end
```

| Capability | Stitched 4-Database Stack | 1 OriginChainDB Instance |
| :--- | :--- | :--- |
| **Transactional SLA & Incident Lookup** | PostgreSQL (`pg`) | `POST $OC_URL/sql` (parameterized `$1, $2`) |
| **Lexical BM25, Phrase Boost, Highlights & Aggs** | Elasticsearch cluster | `POST $OC_URL/es/runbooks/_search` |
| **Dense ANN Similarity + Metadata Filter Pushdown** | Standalone Vector DB | `POST $OC_URL/vector/runbooks_vec/topk` |
| **1..3-Hop Blast-Radius Graph Traversal** | Neo4j cluster | `POST $OC_URL/cypher` |
| **Real-Time Multi-Model Change Stream** | Debezium + Kafka connectors | `GET $OC_URL/cdc/stream` (native WAL SSE) |
| **Credentials, Backups & Governance** | 4 auth models, 4 backup timelines | **1 `OC_URL` + 1 `OC_TOKEN`**, 1 PITR timeline |

---

## Quickstart

### Option A: 10-Second Offline Instant Demo (Zero Credentials Needed)

Clone the repository and run either the terminal 4-modality execution trace or the interactive Next.js 15 web dashboard immediately using the deterministic built-in SRE incident dataset:

```bash
git clone https://github.com/originchaindb/hybrid-graphrag-copilot.git
cd hybrid-graphrag-copilot
npm install

# 1. Run the rich terminal 4-modality trace
npm run demo

# 2. Launch the interactive 4-quadrant web dashboard at http://localhost:3000
npm run dev
```

You can also pass any custom natural-language incident query directly to the CLI demo:

```bash
npm run demo -- "Invoice workers hitting PG_LOCK_TIMEOUT while bulk backfill holds locks"
```

### Option B: 60-Second Live Connection to OriginChainDB

Connect the exact same application to a live **[OriginChainDB](https://originchaindb.com/docs/)** database using the two values from your database's **Connect** dialog and **Access tokens** page:

```bash
cp .env.example .env.local
export OC_URL="https://<your-database-address-from-connect>"
export OC_TOKEN="<your-database-access-token>"

# Idempotently seed SQL tables, ES mappings/docs, HNSW vectors, Cypher graph & CDC slot
npm run seed

# Run the terminal showcase or Next.js dashboard against your live OriginChainDB instance
npm run demo
npm run dev
```

> **Connection Contract:** `OC_URL` is used verbatim as supplied in **Connect**, and `OC_TOKEN` is sent as `Authorization: Bearer $OC_TOKEN`. Every mutating request automatically attaches an `Idempotency-Key` UUID header.

---

## Inside the 4-Modality + CDC Pipeline (`src/engine/`)

### 1. SQL Relational Filter (`POST $OC_URL/sql`)

Retrieves active incident state joined with contractual customer SLA targets using positional parameter binding (`$1`, `$2`):

```typescript
const sqlResult = await client.sqlQuery(
  `SELECT i.incident_id, i.error_code, i.severity, i.entry_service,
          a.account_name, a.sla_plan, a.response_target_minutes, a.compliance_profile
   FROM active_incidents i
   JOIN support_accounts a ON a.account_id = i.account_id
   WHERE i.incident_id = $1 OR i.error_code = $2
   ORDER BY i.opened_at DESC
   LIMIT 5`,
  [primaryLookupKey, secondaryErrorCode],
);
```

### 2. Elasticsearch-Compatible BM25 Query DSL (`POST $OC_URL/es/runbooks/_search`)

Executes compound `bool` queries combining exact `term` boosts on `error_codes`, `match_phrase` proximity scoring, `<mark>` snippet highlighting, and `by_severity` bucket aggregations:

```typescript
const esResult = await client.esSearch("runbooks", {
  size: 5,
  query: {
    bool: {
      should: [
        { multi_match: { query, fields: ["title^3", "error_codes^5", "summary^2", "body"] } },
        { match_phrase: { body: { query, slop: 3, boost: 2.0 } } },
        { term: { error_codes: { value: "ERR_RAFT_QUORUM_429", boost: 6.0 } } },
      ],
      minimum_should_match: 1,
      filter: [{ term: { status: "verified" } }],
    },
  },
  highlight: { pre_tags: ["<mark>"], post_tags: ["</mark>"], fields: { body: {} } },
  aggs: { by_severity: { terms: { field: "severity", size: 5 } } },
});
```

### 3. HNSW Vector Search with Metadata Filter Pushdown (`POST $OC_URL/vector/runbooks_vec/topk`)

Runs high-recall cosine similarity with pre-scored metadata equality filter pushdown so narrow domain filters never starve top-K recall:

```typescript
const vectorHits = await client.vectorSearch("runbooks_vec", {
  query: queryEmbedding,
  k: 5,
  dim: 16,
  metric: "cosine",
  filter: { status: "verified", ...(domainFilter ? { domain: domainFilter } : {}) },
  mode: "high_recall",
});
```

### 4. Cypher 1..3-Hop Blast-Radius Graph Traversal (`POST $OC_URL/cypher`)

Walks 1 to 3 `:DEPENDS_ON` hops upstream from the incident's entry microservice to isolate the deepest degraded or critical root-cause component and its latest operational change:

```typescript
const cypherResult = await client.cypherQuery(
  `MATCH p = (inc:Incident {id: $incidentId})-[:AFFECTS]->(entry:Service)-[:DEPENDS_ON*1..3]->(upstream:Service)
   RETURN inc.id AS incident_id,
          entry.name AS entry_service,
          length(p) - 1 AS hop_depth,
          upstream.name AS upstream_service,
          upstream.health_state AS health_state,
          upstream.p99_latency_ms AS p99_latency_ms,
          upstream.recent_change AS recent_change
   ORDER BY hop_depth ASC`,
  { incidentId: resolvedIncidentId },
);
```

### 5. Reciprocal Rank Fusion (RRF) + Multi-Model WAL CDC (`GET $OC_URL/cdc/stream`)

BM25 lexical rankings and HNSW semantic rankings are fused via Reciprocal Rank Fusion ($k = 60$), with a causal graph alignment bonus applied to runbooks targeting degraded upstream services discovered by Cypher:

$$\text{RRF}(d) = \sum_{m \in \{\text{BM25}, \text{HNSW}\}} \frac{1}{k + \text{rank}_m(d)} + \mathbb{I}[\text{target}(d) \in \text{CypherCausalPath}] \cdot \delta_{\text{graph}}$$

Meanwhile, a single durable replication slot (`copilot_graphrag_slot`) streams LSN-ordered mutations across `sql`, `fulltext`, `vector`, and `graph` over Server-Sent Events (`GET $OC_URL/cdc/stream`) with `Last-Event-ID` cursor resume.

---

## Repository Layout

```text
.
├── src/
│   ├── engine/
│   │   ├── client.ts           # Live Mode (OC_URL + OC_TOKEN) & Instant Demo Mode client
│   │   ├── dataset.ts          # Deterministic SRE incidents, SLAs, runbooks, embeddings & topology
│   │   ├── hybrid-graphrag.ts  # 4-modality execution pipeline + Reciprocal Rank Fusion (RRF)
│   │   ├── seed.ts             # Idempotent live database seeder (`npm run seed`)
│   │   └── cli-demo.ts         # Rich ANSI terminal trace (`npm run demo`)
│   ├── components/
│   │   └── CopilotDashboard.tsx # 4-quadrant inspector, RRF table, CDC SSE ticker & architecture card
│   └── app/
│       ├── api/copilot/route.ts # Next.js 15 App Router JSON endpoint
│       ├── api/cdc/route.ts     # Next.js 15 Server-Sent Events CDC stream endpoint
│       └── page.tsx             # Server-rendered initial GraphRAG trace
├── test/
│   └── hybrid-graphrag.test.ts  # RRF math, mocked OriginChainDB wire contract & boundary tests
└── .github/workflows/ci.yml     # Matrix CI on Node.js 20 and 22
```

---

## Verification & Testing

```bash
npm run typecheck   # Strict TypeScript verification
npm test            # Vitest suite (RRF math, mock HTTP wire contract, SSE stream, demo mode)
npm run demo        # Terminal 4-modality showcase
npm run build       # Production Next.js 15 build
```

---

## Architecture Guides & Interactive Simulators

- **Hybrid RAG Architecture Pillar:** [Architecting hybrid RAG: combining BM25, HNSW vectors, SQL filters and Cypher graphs](https://blogs.originchaindb.com/hybrid-bm25-vector-sql-and-graph-rag-architecture/)
- **Interactive Recall & Sync-Drift Simulator:** [Four stitched databases vs. one unified multimodal engine](https://blogs.originchaindb.com/four-databases-vs-unified-multimodal-simulator/)
- **Graph + Relational OLTP Guide:** [Unifying graph traversals and relational OLTP: running Bolt, OpenCypher and SQL together](https://blogs.originchaindb.com/unifying-graph-databases-and-relational-oltp-for-ai/)
- **Zero-Signup Browser Playground:** [Run the 4-in-1 Hybrid GraphRAG RRF preset live](https://originchaindb.com/playground/?preset=hybrid-rrf&src=github-hybrid-graphrag)

## Learn More

- **OriginChainDB Documentation:** [https://originchaindb.com/docs/](https://originchaindb.com/docs/)
- **Interactive Playground:** [https://originchaindb.com/playground/](https://originchaindb.com/playground/)
- **Official TypeScript/JavaScript SDK:** [`originchaindb`](https://github.com/originchaindb/originchaindb)

## License

Released under the [MIT License](LICENSE).
