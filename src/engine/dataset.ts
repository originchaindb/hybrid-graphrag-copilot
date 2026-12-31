/**
 * Deterministic enterprise incident response dataset + 16-dimensional semantic
 * feature encoder used by both Instant Demo Mode and `npm run seed`.
 */

export const EMBEDDING_DIM = 16;

export interface SupportAccountRow {
  account_id: string;
  account_name: string;
  sla_plan: "mission_critical" | "enterprise" | "growth";
  response_target_minutes: number;
  account_status: "active" | "at_risk";
  annual_contract_usd: number;
  compliance_profile: string;
}

export interface ActiveIncidentRow {
  incident_id: string;
  account_id: string;
  error_code: string;
  severity: "sev1" | "sev2" | "sev3";
  status: "investigating" | "mitigating" | "monitoring";
  entry_service: string;
  region_group: string;
  opened_at: string;
  symptom_summary: string;
}

export interface RunbookDocument {
  id: string;
  title: string;
  domain: "consensus" | "transactions" | "vector" | "streaming";
  severity: "sev1" | "sev2" | "sev3";
  status: "verified" | "draft";
  error_codes: string[];
  target_service: string;
  updated_at: string;
  summary: string;
  body: string;
  remediation_steps: string[];
}

export interface ServiceGraphNode {
  id: string;
  name: string;
  layer: "edge" | "application" | "engine" | "storage";
  owner_team: string;
  health_state: "healthy" | "degraded" | "critical";
  p99_latency_ms: number;
  recent_change: string;
}

export interface ServiceDependencyEdge {
  from_service: string;
  to_service: string;
  call_mode: "sync_rpc" | "quorum_append" | "mvcc_lock" | "ann_probe" | "wal_tail";
}

export interface IncidentAffectsEdge {
  incident_id: string;
  service_id: string;
}

export interface CopilotPreset {
  id: string;
  label: string;
  badge: string;
  incidentId: string;
  query: string;
  domainFilter?: RunbookDocument["domain"];
}

/**
 * 16 semantic concept axes so cosine similarity over `EMBEDDING_DIM = 16`
 * genuinely captures domain meaning even when exact error codes are absent.
 */
const SEMANTIC_AXES: ReadonlyArray<ReadonlyArray<string>> = [
  ["raft", "quorum", "consensus", "leader", "election", "majority", "429", "err_raft_quorum_429"],
  ["wal", "fsync", "journal", "disk", "iops", "flush", "nvme", "commit"],
  ["backpressure", "throttle", "queue", "overload", "saturation", "spike", "reject"],
  ["checkout", "payment", "ledger", "order", "write", "mutation"],
  ["lock", "mvcc", "deadlock", "contention", "pg_lock_timeout", "blocker", "wait"],
  ["transaction", "serializable", "snapshot", "isolation", "rollback", "commit", "invoice", "billing"],
  ["batch", "long-running", "vacuum", "index", "migration", "ddl"],
  ["vector", "hnsw", "embedding", "cosine", "ann", "recall", "vec_hnsw_ef_saturated"],
  ["ef_search", "graph", "neighbor", "shard", "filter", "pushdown", "semantic", "copilot"],
  ["memory", "cache", "rss", "heap", "quantization", "latency", "p99"],
  ["cdc", "stream", "slot", "replication", "lag", "cursor", "lsn", "cdc_slot_lag_high"],
  ["webhook", "outbox", "consumer", "sse", "event", "delivery", "ack", "checkpoint"],
  ["retention", "segment", "pin", "archive", "watermark", "handoff"],
  ["timeout", "error", "alert", "degraded", "critical", "outage", "sev1"],
  ["mitigate", "drain", "throttle", "failover", "tune", "restart", "remediate"],
  ["sla", "enterprise", "tenant", "account", "compliance", "audit"],
];

/**
 * Deterministic 16-dimensional L2-normalized semantic vector generator.
 * Requires zero external API keys while providing true semantic retrieval.
 */
export function computeDeterministicEmbedding(text: string): number[] {
  const normalized = text.toLowerCase();
  const tokens = normalized.split(/[^a-z0-9_]+/).filter(Boolean);
  const raw = new Array<number>(EMBEDDING_DIM).fill(0.02);

  for (let axisIdx = 0; axisIdx < SEMANTIC_AXES.length; axisIdx++) {
    const vocabulary = SEMANTIC_AXES[axisIdx]!;
    for (const term of vocabulary) {
      if (normalized.includes(term)) {
        raw[axisIdx]! += 1.15;
      }
      for (const tok of tokens) {
        if (tok === term) {
          raw[axisIdx]! += 0.85;
        } else if (tok.length >= 4 && (term.startsWith(tok) || tok.startsWith(term))) {
          raw[axisIdx]! += 0.35;
        }
      }
    }
  }

  // Deterministic lexical hash residual so distinct phrases never collapse to identical vectors
  for (const tok of tokens) {
    let h = 2166136261;
    for (let i = 0; i < tok.length; i++) {
      h ^= tok.charCodeAt(i);
      h = Math.imul(h, 16777619);
    }
    const bucket = Math.abs(h) % EMBEDDING_DIM;
    raw[bucket]! += 0.08;
  }

  const norm = Math.sqrt(raw.reduce((acc, v) => acc + v * v, 0)) || 1;
  return raw.map((v) => Number((v / norm).toFixed(6)));
}

export function cosineSimilarity(a: readonly number[], b: readonly number[]): number {
  const len = Math.min(a.length, b.length);
  let dot = 0;
  let normA = 0;
  let normB = 0;
  for (let i = 0; i < len; i++) {
    const av = a[i] ?? 0;
    const bv = b[i] ?? 0;
    dot += av * bv;
    normA += av * av;
    normB += bv * bv;
  }
  if (normA === 0 || normB === 0) return 0;
  return dot / (Math.sqrt(normA) * Math.sqrt(normB));
}

export const SUPPORT_ACCOUNTS: ReadonlyArray<SupportAccountRow> = [
  {
    account_id: "acct-northstar",
    account_name: "Northstar Global Payments",
    sla_plan: "mission_critical",
    response_target_minutes: 15,
    account_status: "active",
    annual_contract_usd: 480000,
    compliance_profile: "PCI-DSS + SOC2-Type2",
  },
  {
    account_id: "acct-meridian",
    account_name: "Meridian Autonomous Logistics",
    sla_plan: "mission_critical",
    response_target_minutes: 15,
    account_status: "at_risk",
    annual_contract_usd: 360000,
    compliance_profile: "ISO-27001 + SOC2-Type2",
  },
  {
    account_id: "acct-cobalt",
    account_name: "Cobalt Clinical AI",
    sla_plan: "enterprise",
    response_target_minutes: 30,
    account_status: "active",
    annual_contract_usd: 215000,
    compliance_profile: "HIPAA + SOC2-Type2",
  },
  {
    account_id: "acct-veridian",
    account_name: "Veridian Retail Commerce",
    sla_plan: "enterprise",
    response_target_minutes: 30,
    account_status: "active",
    annual_contract_usd: 145000,
    compliance_profile: "SOC2-Type2",
  },
];

export const ACTIVE_INCIDENTS: ReadonlyArray<ActiveIncidentRow> = [
  {
    incident_id: "INC-4821",
    account_id: "acct-northstar",
    error_code: "ERR_RAFT_QUORUM_429",
    severity: "sev1",
    status: "investigating",
    entry_service: "checkout-api",
    region_group: "eu-central-ha",
    opened_at: "2026-12-31T14:12:08Z",
    symptom_summary:
      "Checkout mutations returning ERR_RAFT_QUORUM_429 with p99 write latency spiking to 410 ms during WAL fsync stalls.",
  },
  {
    incident_id: "INC-4835",
    account_id: "acct-meridian",
    error_code: "PG_LOCK_TIMEOUT",
    severity: "sev1",
    status: "mitigating",
    entry_service: "billing-invoicer",
    region_group: "us-east-ha",
    opened_at: "2026-12-31T14:24:41Z",
    symptom_summary:
      "Invoice finalization workers failing with PG_LOCK_TIMEOUT after concurrent backfill batch held row locks > 5000 ms.",
  },
  {
    incident_id: "INC-4849",
    account_id: "acct-cobalt",
    error_code: "VEC_HNSW_EF_SATURATED",
    severity: "sev2",
    status: "investigating",
    entry_service: "clinical-copilot-api",
    region_group: "us-west-ha",
    opened_at: "2026-12-31T14:31:19Z",
    symptom_summary:
      "Clinical retrieval copilot reporting VEC_HNSW_EF_SATURATED and low recall on narrow specialty filters.",
  },
  {
    incident_id: "INC-4862",
    account_id: "acct-veridian",
    error_code: "CDC_SLOT_LAG_HIGH",
    severity: "sev2",
    status: "monitoring",
    entry_service: "webhook-dispatcher",
    region_group: "eu-west-ha",
    opened_at: "2026-12-31T14:39:55Z",
    symptom_summary:
      "Order event downstream webhook relay trailing head LSN by 18 WAL segments (CDC_SLOT_LAG_HIGH) due to unacknowledged cursor.",
  },
];

export const RUNBOOKS: ReadonlyArray<RunbookDocument> = [
  {
    id: "rb-raft-quorum-429",
    title: "Mitigating ERR_RAFT_QUORUM_429 Consensus Write Backpressure & WAL Fsync Stalls",
    domain: "consensus",
    severity: "sev1",
    status: "verified",
    error_codes: ["ERR_RAFT_QUORUM_429", "RAFT_APPEND_BACKPRESSURE"],
    target_service: "wal-fsync-journal",
    updated_at: "2026-12-28T09:15:00Z",
    summary:
      "Resolves quorum commit queue saturation caused by underlying WAL fsync latency spikes during burst ledger writes or telemetry flush contention.",
    body:
      "When checkout-api or ledger-writer emits ERR_RAFT_QUORUM_429, consensus-raft-core has exceeded its bounded in-flight quorum append window waiting on wal-fsync-journal commit acknowledgements. Verify disk flush p99 latency on wal-fsync-journal, suspend non-essential telemetry compaction jobs competing for NVMe write IOPS, enable group-commit batching (2 ms window), and honour Retry-After jitter on idempotent writes.",
    remediation_steps: [
      "Inspect wal-fsync-journal p99 commit duration; pause background audit-export compaction on the storage volume.",
      "Enable 2 ms WAL group-commit coalescing on consensus-raft-core to amortize fsync calls across concurrent ledger mutations.",
      "Verify Idempotency-Key replay protection on checkout-api and cap client retry concurrency with exponential jitter.",
    ],
  },
  {
    id: "rb-raft-leader-stepdown",
    title: "Consensus Leader Step-Down & Standby Replica Catch-Up Procedure",
    domain: "consensus",
    severity: "sev2",
    status: "verified",
    error_codes: ["ERR_RAFT_LEADER_STEPDOWN", "ERR_RAFT_QUORUM_429"],
    target_service: "consensus-raft-core",
    updated_at: "2026-12-20T16:40:00Z",
    summary:
      "Safe leader transfer when a single consensus voter exhibits asymmetric network or storage latency.",
    body:
      "If one voter in consensus-raft-core lags behind head LSN while peer replicas show sub-2ms WAL flush latency, transfer leadership cleanly to the caught-up voter rather than raising client timeouts. Confirm quorum health before draining the degraded node.",
    remediation_steps: [
      "Confirm peer voter LSN lag is zero on standby consensus nodes.",
      "Execute graceful Raft leadership transfer and monitor ERR_RAFT_QUORUM_429 drop to zero within 1 heartbeat interval.",
    ],
  },
  {
    id: "rb-mvcc-lock-timeout",
    title: "Resolving PG_LOCK_TIMEOUT & MVCC Row-Lock Contention on High-Throughput Ledgers",
    domain: "transactions",
    severity: "sev1",
    status: "verified",
    error_codes: ["PG_LOCK_TIMEOUT", "MVCC_SERIALIZATION_CONFLICT"],
    target_service: "mvcc-lock-manager",
    updated_at: "2026-12-29T11:30:00Z",
    summary:
      "Eliminates cascading lock wait timeouts when bulk backfill transactions collide with real-time billing-invoicer updates.",
    body:
      "PG_LOCK_TIMEOUT in billing-invoicer or subscription-engine occurs when an uncommitted bulk UPDATE holds exclusive row locks in mvcc-lock-manager across thousands of keys. Cancel the blocking long-running backfill query via /queries/:id/cancel, rewrite batch updates into bounded keyset chunks of 500 rows, and set lock_timeout = 1500ms on interactive workers.",
    remediation_steps: [
      "List active long-running blockers in mvcc-lock-manager and cancel the unchunked backfill statement via POST /v1/queries/:id/cancel.",
      "Switch bulk invoice reconciliation to keyset-paginated 500-row autocommit batches.",
      "Verify active PG_LOCK_TIMEOUT rate returns to 0 and MVCC snapshot GC advances.",
    ],
  },
  {
    id: "rb-mvcc-deadlock-ordering",
    title: "Preventing Multi-Row MVCC Deadlocks via Canonical Primary-Key Ordering",
    domain: "transactions",
    severity: "sev2",
    status: "verified",
    error_codes: ["PG_DEADLOCK_DETECTED", "PG_LOCK_TIMEOUT"],
    target_service: "subscription-engine",
    updated_at: "2026-12-18T14:10:00Z",
    summary:
      "Enforces deterministic key sort order on multi-item subscription mutations.",
    body:
      "Concurrent transactions mutating overlapping account line-items in opposite key orders trigger MVCC cycle aborts or PG_LOCK_TIMEOUT stalls. Sort target primary keys in ascending UTF-8 binary order prior to acquiring row locks in subscription-engine.",
    remediation_steps: [
      "Sort multi-row mutation payloads by primary key before BEGIN.",
      "Keep external webhook HTTP calls strictly outside open MVCC transactions.",
    ],
  },
  {
    id: "rb-hnsw-filtered-recall",
    title: "Tuning VEC_HNSW_EF_SATURATED & Filtered ANN Search Pushdown Recall",
    domain: "vector",
    severity: "sev2",
    status: "verified",
    error_codes: ["VEC_HNSW_EF_SATURATED", "FILTERED_SEARCH_INCOMPLETE"],
    target_service: "hnsw-ann-shard",
    updated_at: "2026-12-30T08:05:00Z",
    summary:
      "Restores high recall and sub-15ms p99 latency when highly selective metadata filters exhaust the HNSW graph expansion budget.",
    body:
      "When clinical-copilot-api queries hnsw-ann-shard with narrow metadata predicates (< 2% selectivity), post-filtering top-K candidates starves results and triggers VEC_HNSW_EF_SATURATED. Enable pre-scored metadata filter pushdown inside OriginChainDB vector topk (mode: high_recall) and rebuild fragmented HNSW layers if tombstoned vector deletes exceed 15%.",
    remediation_steps: [
      "Pass structured equality filters directly in POST /vector/runbooks_vec/topk with mode = 'high_recall' instead of post-filtering in application memory.",
      "Inspect GET /vector/runbooks_vec/hnsw-health; if tombstoned nodes exceed 15%, trigger an online POST /vector/runbooks_vec/rebuild-hnsw.",
      "Combine BM25 exact terminology matching with HNSW semantic scoring via Reciprocal Rank Fusion (k = 60).",
    ],
  },
  {
    id: "rb-vector-dim-contract",
    title: "Preventing Embedding Dimension Drift & Model Mismatch Across Vector Collections",
    domain: "vector",
    severity: "sev3",
    status: "verified",
    error_codes: ["VEC_DIM_MISMATCH"],
    target_service: "retrieval-router",
    updated_at: "2026-12-15T10:20:00Z",
    summary:
      "Pins embedder model metadata on schema registration so mixed-dimension writes fail fast.",
    body:
      "Declare the expected vector dimension and embedder identifier on schema registration so retrieval-router never mixes incompatible dense representations in hnsw-ann-shard.",
    remediation_steps: [
      "Pin dim and metric = 'cosine' in every vector put and topk request.",
      "Re-embed stale documents through a shadow collection before switching traffic.",
    ],
  },
  {
    id: "rb-cdc-slot-lag",
    title: "Draining CDC_SLOT_LAG_HIGH & Unpinning Stalled Multi-Model Replication Slots",
    domain: "streaming",
    severity: "sev2",
    status: "verified",
    error_codes: ["CDC_SLOT_LAG_HIGH", "CDC_CURSOR_EXPIRED"],
    target_service: "wal-segment-reader",
    updated_at: "2026-12-30T19:45:00Z",
    summary:
      "Recovers lagging CDC replication slots when downstream consumers stop acknowledging cursors and pin WAL retention segments.",
    body:
      "CDC_SLOT_LAG_HIGH alerts fire when a durable slot in wal-segment-reader accumulates unacknowledged WAL segments because cdc-outbox-relay failed to POST /cdc/slots/:slot/ack or stalled on slow downstream webhook endpoints. Inspect GET /cdc/slots/:slot for confirmed_lsn vs head_lsn, resume SSE streaming with Last-Event-ID set to confirmed_cursor, and advance ack checkpoints per batch.",
    remediation_steps: [
      "Query GET /cdc/slots/copilot_graphrag_slot to inspect confirmed_lsn, head_lsn, and lag_segments.",
      "Reconnect cdc-outbox-relay to GET /cdc/stream with Last-Event-ID = confirmed_cursor for gapless WAL resume without re-snapshotting.",
      "Acknowledge processed batches monotonically via POST /cdc/slots/copilot_graphrag_slot/ack to release pinned WAL segments.",
    ],
  },
  {
    id: "rb-sse-reconnect-resume",
    title: "Gapless SSE Stream Reconnection with Last-Event-ID Checkpoints",
    domain: "streaming",
    severity: "sev3",
    status: "verified",
    error_codes: ["CDC_STREAM_DISCONNECT"],
    target_service: "cdc-outbox-relay",
    updated_at: "2026-12-22T13:00:00Z",
    summary:
      "Configures zero-duplicate Server-Sent Events consumption across proxy idle timeouts.",
    body:
      "Set heartbeat_ms = 15000 on GET /cdc/stream and persist each frame's cursor id before dispatching webhooks in cdc-outbox-relay so reconnects resume cleanly from the exact WAL op_index.",
    remediation_steps: [
      "Configure heartbeat_ms = 15000 to keep reverse-proxy connections warm.",
      "Persist event.cursor atomically with consumer state before acknowledging the slot.",
    ],
  },
];

export const SERVICE_NODES: ReadonlyArray<ServiceGraphNode> = [
  // Path 1: INC-4821 (checkout-api -> ledger-writer -> consensus-raft-core -> wal-fsync-journal)
  {
    id: "checkout-api",
    name: "checkout-api",
    layer: "edge",
    owner_team: "payments-edge",
    health_state: "degraded",
    p99_latency_ms: 412,
    recent_change: "v2026.12.4 deployed 3h ago (no config diff)",
  },
  {
    id: "ledger-writer",
    name: "ledger-writer",
    layer: "application",
    owner_team: "core-ledger",
    health_state: "degraded",
    p99_latency_ms: 398,
    recent_change: "Batch retry limit kept at 3",
  },
  {
    id: "consensus-raft-core",
    name: "consensus-raft-core",
    layer: "engine",
    owner_team: "storage-consensus",
    health_state: "degraded",
    p99_latency_ms: 385,
    recent_change: "In-flight append window at 96% capacity",
  },
  {
    id: "wal-fsync-journal",
    name: "wal-fsync-journal",
    layer: "storage",
    owner_team: "storage-consensus",
    health_state: "critical",
    p99_latency_ms: 374,
    recent_change: "Audit-export compaction job started 14:10Z on shared NVMe volume",
  },

  // Path 2: INC-4835 (billing-invoicer -> subscription-engine -> mvcc-lock-manager)
  {
    id: "billing-invoicer",
    name: "billing-invoicer",
    layer: "edge",
    owner_team: "finops-billing",
    health_state: "degraded",
    p99_latency_ms: 5012,
    recent_change: "End-of-month invoice run triggered 14:20Z",
  },
  {
    id: "subscription-engine",
    name: "subscription-engine",
    layer: "application",
    owner_team: "finops-billing",
    health_state: "degraded",
    p99_latency_ms: 4995,
    recent_change: "Waiting on row locks in subscription_items",
  },
  {
    id: "mvcc-lock-manager",
    name: "mvcc-lock-manager",
    layer: "engine",
    owner_team: "query-execution",
    health_state: "critical",
    p99_latency_ms: 4980,
    recent_change: "Unchunked backfill query q-01jg9x holding 48,200 exclusive row locks",
  },

  // Path 3: INC-4849 (clinical-copilot-api -> retrieval-router -> hnsw-ann-shard)
  {
    id: "clinical-copilot-api",
    name: "clinical-copilot-api",
    layer: "edge",
    owner_team: "applied-ai",
    health_state: "degraded",
    p99_latency_ms: 148,
    recent_change: "Added narrow specialty metadata filter in client post-filter",
  },
  {
    id: "retrieval-router",
    name: "retrieval-router",
    layer: "application",
    owner_team: "applied-ai",
    health_state: "degraded",
    p99_latency_ms: 132,
    recent_change: "Calling fast mode without filter pushdown",
  },
  {
    id: "hnsw-ann-shard",
    name: "hnsw-ann-shard",
    layer: "engine",
    owner_team: "vector-search",
    health_state: "critical",
    p99_latency_ms: 118,
    recent_change: "22% tombstoned vectors after nightly corpus rotation; ef_search exhausted",
  },

  // Path 4: INC-4862 (webhook-dispatcher -> cdc-outbox-relay -> wal-segment-reader)
  {
    id: "webhook-dispatcher",
    name: "webhook-dispatcher",
    layer: "edge",
    owner_team: "platform-events",
    health_state: "degraded",
    p99_latency_ms: 890,
    recent_change: "Downstream partner endpoint timeout increased to 30s",
  },
  {
    id: "cdc-outbox-relay",
    name: "cdc-outbox-relay",
    layer: "application",
    owner_team: "platform-events",
    health_state: "degraded",
    p99_latency_ms: 845,
    recent_change: "Ack loop blocked behind synchronous webhook delivery",
  },
  {
    id: "wal-segment-reader",
    name: "wal-segment-reader",
    layer: "storage",
    owner_team: "storage-consensus",
    health_state: "critical",
    p99_latency_ms: 42,
    recent_change: "Replication slot copilot_graphrag_slot pinning 18 WAL segments (288 MiB)",
  },
];

export const SERVICE_DEPENDENCIES: ReadonlyArray<ServiceDependencyEdge> = [
  { from_service: "checkout-api", to_service: "ledger-writer", call_mode: "sync_rpc" },
  { from_service: "ledger-writer", to_service: "consensus-raft-core", call_mode: "quorum_append" },
  { from_service: "consensus-raft-core", to_service: "wal-fsync-journal", call_mode: "wal_tail" },

  { from_service: "billing-invoicer", to_service: "subscription-engine", call_mode: "sync_rpc" },
  { from_service: "subscription-engine", to_service: "mvcc-lock-manager", call_mode: "mvcc_lock" },

  { from_service: "clinical-copilot-api", to_service: "retrieval-router", call_mode: "sync_rpc" },
  { from_service: "retrieval-router", to_service: "hnsw-ann-shard", call_mode: "ann_probe" },

  { from_service: "webhook-dispatcher", to_service: "cdc-outbox-relay", call_mode: "sync_rpc" },
  { from_service: "cdc-outbox-relay", to_service: "wal-segment-reader", call_mode: "wal_tail" },
];

export const INCIDENT_AFFECTS: ReadonlyArray<IncidentAffectsEdge> = [
  { incident_id: "INC-4821", service_id: "checkout-api" },
  { incident_id: "INC-4835", service_id: "billing-invoicer" },
  { incident_id: "INC-4849", service_id: "clinical-copilot-api" },
  { incident_id: "INC-4862", service_id: "webhook-dispatcher" },
];

export interface DemoCdcEvent {
  cursor: string;
  lsn: number;
  op_index: number;
  ts_micros: number;
  tx_id: string;
  model: "sql" | "fulltext" | "vector" | "graph";
  op: "insert" | "upsert";
  collection: string;
  record_id: string;
  summary: string;
  payload: Record<string, unknown>;
}

export const DEMO_CDC_EVENTS: ReadonlyArray<DemoCdcEvent> = [
  {
    cursor: "000000482910:0000",
    lsn: 482910,
    op_index: 0,
    ts_micros: 1798726328104000,
    tx_id: "tx-01jga0r9k",
    model: "sql",
    op: "upsert",
    collection: "active_incidents",
    record_id: "INC-4821",
    summary: "SQL row upsert on active_incidents (INC-4821 sev1 ERR_RAFT_QUORUM_429)",
    payload: {
      kind: "sql",
      after: {
        incident_id: "INC-4821",
        error_code: "ERR_RAFT_QUORUM_429",
        severity: "sev1",
        entry_service: "checkout-api",
      },
    },
  },
  {
    cursor: "000000482911:0001",
    lsn: 482911,
    op_index: 1,
    ts_micros: 1798726328420000,
    tx_id: "tx-01jga0rb2",
    model: "graph",
    op: "upsert",
    collection: "Service",
    record_id: "wal-fsync-journal",
    summary: "Graph node property update (:Service {id: 'wal-fsync-journal', health_state: 'critical'})",
    payload: {
      kind: "graph",
      role: "node",
      label: "Service",
      properties: {
        id: "wal-fsync-journal",
        health_state: "critical",
        p99_latency_ms: 374,
      },
    },
  },
  {
    cursor: "000000482912:0000",
    lsn: 482912,
    op_index: 0,
    ts_micros: 1798726328890000,
    tx_id: "tx-01jga0rd8",
    model: "fulltext",
    op: "upsert",
    collection: "esidx.runbooks",
    record_id: "rb-raft-quorum-429",
    summary: "BM25 postings indexed in es/runbooks for rb-raft-quorum-429 (68 tokens)",
    payload: {
      kind: "fulltext",
      field: "body",
      token_count: 68,
    },
  },
  {
    cursor: "000000482913:0000",
    lsn: 482913,
    op_index: 0,
    ts_micros: 1798726329150000,
    tx_id: "tx-01jga0rf1",
    model: "vector",
    op: "upsert",
    collection: "runbooks_vec",
    record_id: "rb-raft-quorum-429",
    summary: "HNSW vector point upserted in runbooks_vec (dim=16, cosine, domain=consensus)",
    payload: {
      kind: "vector",
      dimension: EMBEDDING_DIM,
      sparse: false,
      metadata: { domain: "consensus", severity: "sev1", status: "verified" },
    },
  },
  {
    cursor: "000000482914:0000",
    lsn: 482914,
    op_index: 0,
    ts_micros: 1798726330012000,
    tx_id: "tx-01jga0rkp",
    model: "sql",
    op: "upsert",
    collection: "active_incidents",
    record_id: "INC-4835",
    summary: "SQL row upsert on active_incidents (INC-4835 sev1 PG_LOCK_TIMEOUT)",
    payload: {
      kind: "sql",
      after: {
        incident_id: "INC-4835",
        error_code: "PG_LOCK_TIMEOUT",
        severity: "sev1",
        entry_service: "billing-invoicer",
      },
    },
  },
  {
    cursor: "000000482915:0000",
    lsn: 482915,
    op_index: 0,
    ts_micros: 1798726330640000,
    tx_id: "tx-01jga0rmz",
    model: "graph",
    op: "upsert",
    collection: "DEPENDS_ON",
    record_id: "consensus-raft-core->wal-fsync-journal",
    summary: "Graph relationship synced (:Service {id:'consensus-raft-core'})-[:DEPENDS_ON]->(:Service {id:'wal-fsync-journal'})",
    payload: {
      kind: "graph",
      role: "edge",
      label: "DEPENDS_ON",
      from: "consensus-raft-core",
      to: "wal-fsync-journal",
    },
  },
];

export const COPILOT_PRESETS: ReadonlyArray<CopilotPreset> = [
  {
    id: "preset-raft-quorum",
    label: "INC-4821 · Raft Quorum 429",
    badge: "ERR_RAFT_QUORUM_429",
    incidentId: "INC-4821",
    query:
      "Checkout writes failing with ERR_RAFT_QUORUM_429 and high p99 latency during WAL fsync commit spike",
  },
  {
    id: "preset-pg-lock",
    label: "INC-4835 · MVCC Lock Timeout",
    badge: "PG_LOCK_TIMEOUT",
    incidentId: "INC-4835",
    query:
      "Invoice workers hitting PG_LOCK_TIMEOUT row lock contention while bulk backfill transaction is active",
  },
  {
    id: "preset-hnsw-recall",
    label: "INC-4849 · HNSW Filtered Recall",
    badge: "VEC_HNSW_EF_SATURATED",
    incidentId: "INC-4849",
    query:
      "Semantic retrieval copilot emitting VEC_HNSW_EF_SATURATED and dropping matches under selective metadata filters",
  },
  {
    id: "preset-cdc-lag",
    label: "INC-4862 · Multi-Model CDC Lag",
    badge: "CDC_SLOT_LAG_HIGH",
    incidentId: "INC-4862",
    query:
      "Downstream webhook relay lagging 18 WAL segments with CDC_SLOT_LAG_HIGH and unacknowledged slot cursor",
  },
];
