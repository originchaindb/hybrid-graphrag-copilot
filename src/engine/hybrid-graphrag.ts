/**
 * 4-in-1 Hybrid GraphRAG Pipeline powered by a single OriginChainDB engine:
 *   1. SQL Relational Filter (`POST $OC_URL/sql`)
 *   2. Elasticsearch-Compatible BM25 DSL (`POST $OC_URL/es/runbooks/_search`)
 *   3. HNSW Vector Similarity Search (`POST $OC_URL/vector/runbooks_vec/topk`)
 *   4. Cypher 1..3-Hop Graph Blast-Radius Traversal (`POST $OC_URL/cypher`)
 *   5. Reciprocal Rank Fusion (RRF) + Multi-Model CDC Context Synthesis
 */

import {
  OriginChainDBClient,
  type CdcEvent,
  type EngineMode,
  type EsSearchRequest,
  type RequestTrace,
  type VectorHit,
} from "./client";
import {
  ACTIVE_INCIDENTS,
  computeDeterministicEmbedding,
  EMBEDDING_DIM,
  RUNBOOKS,
  type RunbookDocument,
} from "./dataset";

export interface HybridGraphRagInput {
  query: string;
  incidentId?: string;
  domainFilter?: RunbookDocument["domain"];
  topK?: number;
  rrfK?: number;
}

export interface SqlIncidentContextRow {
  incident_id: string;
  error_code: string;
  severity: string;
  incident_status: string;
  entry_service: string;
  region_group: string;
  opened_at: string;
  symptom_summary: string;
  account_id: string;
  account_name: string;
  sla_plan: string;
  response_target_minutes: number;
  account_status: string;
  annual_contract_usd: number;
  compliance_profile: string;
}

export interface CypherBlastRadiusHop {
  incident_id: string;
  entry_service: string;
  hop_depth: number;
  upstream_service: string;
  upstream_layer: string;
  health_state: string;
  owner_team: string;
  p99_latency_ms: number;
  call_mode: string;
  recent_change: string;
  causal_path: string;
}

export interface RankedModalityItem {
  id: string;
  score: number;
  highlight?: string;
  source?: Partial<RunbookDocument>;
}

export interface RrfFusedDocument {
  id: string;
  title: string;
  domain: string;
  severity: string;
  targetService: string;
  rrfScore: number;
  graphBoostApplied: boolean;
  bm25Rank: number | null;
  bm25Score: number | null;
  vectorRank: number | null;
  vectorScore: number | null;
  matchedModalities: Array<"bm25" | "hnsw" | "cypher_causal">;
  highlightSnippet: string;
  remediationSteps: string[];
}

export interface HybridGraphRagResult {
  mode: EngineMode;
  query: string;
  detectedErrorCodes: string[];
  resolvedIncidentId: string;
  latency: {
    sqlMs: number;
    elasticsearchMs: number;
    vectorMs: number;
    cypherMs: number;
    cdcMs: number;
    fusionMs: number;
    totalWallClockMs: number;
  };
  sql: {
    statement: string;
    params: unknown[];
    rows: SqlIncidentContextRow[];
  };
  elasticsearch: {
    index: string;
    dsl: EsSearchRequest;
    totalHits: number;
    hits: Array<{
      id: string;
      score: number;
      title: string;
      severity: string;
      targetService: string;
      highlight: string;
    }>;
    severityBuckets: Array<{ key: string; doc_count: number }>;
  };
  vector: {
    collection: string;
    dim: number;
    metric: "cosine";
    filter: Record<string, unknown>;
    hits: Array<{
      id: string;
      score: number;
      title: string;
      domain: string;
      targetService: string;
    }>;
  };
  cypher: {
    statement: string;
    params: Record<string, unknown>;
    hops: CypherBlastRadiusHop[];
    rootCauseService: CypherBlastRadiusHop | null;
  };
  cdc: {
    slot: string;
    headLsn: number;
    events: CdcEvent[];
  };
  fusedRanking: RrfFusedDocument[];
  copilotSynthesis: {
    headline: string;
    slaDirective: string;
    causalChainSummary: string;
    primaryRunbookId: string | null;
    recommendedActions: string[];
  };
  traces: RequestTrace[];
}

const ERROR_CODE_REGEX = /\b(?:ERR_[A-Z0-9_]+|PG_[A-Z0-9_]+|VEC_[A-Z0-9_]+|CDC_[A-Z0-9_]+|RAFT_[A-Z0-9_]+|MVCC_[A-Z0-9_]+)\b/gi;
const INCIDENT_ID_REGEX = /\bINC-\d{4,6}\b/i;

export function extractErrorCodes(query: string): string[] {
  const matches = query.match(ERROR_CODE_REGEX) ?? [];
  return Array.from(new Set(matches.map((m) => m.toUpperCase())));
}

/**
 * Pure Reciprocal Rank Fusion (`RRF(d) = sum_{m} 1 / (k + rank_m(d))`),
 * where `rank_m(d)` is 1-indexed (`1, 2, 3, ...`) and `k` defaults to `60`.
 * Optionally applies an additive graph-alignment bonus when a runbook targets
 * a degraded/critical upstream service discovered via Cypher traversal.
 */
export function reciprocalRankFusion(
  bm25Hits: ReadonlyArray<RankedModalityItem>,
  vectorHits: ReadonlyArray<RankedModalityItem>,
  options: {
    k?: number;
    causalTargetServices?: ReadonlySet<string>;
    causalBonus?: number;
  } = {},
): RrfFusedDocument[] {
  const k = options.k ?? 60;
  if (k <= 0 || !Number.isFinite(k)) {
    throw new RangeError("RRF constant k must be a positive finite number");
  }
  const causalServices = options.causalTargetServices ?? new Set<string>();
  const causalBonus = options.causalBonus ?? 0.0045;

  const catalogById = new Map<string, RunbookDocument>(RUNBOOKS.map((r) => [r.id, r]));
  const docIds = new Set<string>();
  bm25Hits.forEach((h) => docIds.add(h.id));
  vectorHits.forEach((h) => docIds.add(h.id));

  const bm25Index = new Map<string, { rank: number; item: RankedModalityItem }>();
  bm25Hits.forEach((item, idx) => {
    if (!bm25Index.has(item.id)) {
      bm25Index.set(item.id, { rank: idx + 1, item });
    }
  });

  const vectorIndex = new Map<string, { rank: number; item: RankedModalityItem }>();
  vectorHits.forEach((item, idx) => {
    if (!vectorIndex.has(item.id)) {
      vectorIndex.set(item.id, { rank: idx + 1, item });
    }
  });

  const fused: RrfFusedDocument[] = [];

  for (const id of docIds) {
    const bm25Entry = bm25Index.get(id);
    const vecEntry = vectorIndex.get(id);
    const fallbackDoc = catalogById.get(id);
    const liveSource = bm25Entry?.item.source ?? vecEntry?.item.source;

    const title = liveSource?.title ?? fallbackDoc?.title ?? id;
    const domain = liveSource?.domain ?? fallbackDoc?.domain ?? "general";
    const severity = liveSource?.severity ?? fallbackDoc?.severity ?? "sev2";
    const targetService = liveSource?.target_service ?? fallbackDoc?.target_service ?? "unknown";
    const remediationSteps =
      liveSource?.remediation_steps ?? fallbackDoc?.remediation_steps ?? [];

    let score = 0;
    const modalities: Array<"bm25" | "hnsw" | "cypher_causal"> = [];

    if (bm25Entry) {
      score += 1 / (k + bm25Entry.rank);
      modalities.push("bm25");
    }
    if (vecEntry) {
      score += 1 / (k + vecEntry.rank);
      modalities.push("hnsw");
    }

    const graphBoostApplied = causalServices.has(targetService);
    if (graphBoostApplied) {
      score += causalBonus;
      modalities.push("cypher_causal");
    }

    const highlightSnippet =
      bm25Entry?.item.highlight ??
      liveSource?.summary ??
      fallbackDoc?.summary ??
      "Matched via dense HNSW semantic similarity.";

    fused.push({
      id,
      title,
      domain,
      severity,
      targetService,
      rrfScore: Number(score.toFixed(6)),
      graphBoostApplied,
      bm25Rank: bm25Entry?.rank ?? null,
      bm25Score: bm25Entry ? bm25Entry.item.score : null,
      vectorRank: vecEntry?.rank ?? null,
      vectorScore: vecEntry ? vecEntry.item.score : null,
      matchedModalities: modalities,
      highlightSnippet,
      remediationSteps,
    });
  }

  return fused.sort((a, b) => b.rrfScore - a.rrfScore || a.id.localeCompare(b.id));
}

export const SQL_INCIDENT_SLA_QUERY = `SELECT
  i.incident_id,
  i.error_code,
  i.severity,
  i.status AS incident_status,
  i.entry_service,
  i.region_group,
  i.opened_at,
  i.symptom_summary,
  a.account_id,
  a.account_name,
  a.sla_plan,
  a.response_target_minutes,
  a.account_status,
  a.annual_contract_usd,
  a.compliance_profile
FROM active_incidents i
JOIN support_accounts a ON a.account_id = i.account_id
WHERE i.incident_id = $1 OR i.error_code = $2
ORDER BY i.opened_at DESC
LIMIT 5`;

export const CYPHER_BLAST_RADIUS_QUERY = `MATCH p = (inc:Incident {id: $incidentId})-[:AFFECTS]->(entry:Service)-[:DEPENDS_ON*1..3]->(upstream:Service)
RETURN
  inc.id AS incident_id,
  entry.name AS entry_service,
  length(p) - 1 AS hop_depth,
  upstream.name AS upstream_service,
  upstream.layer AS upstream_layer,
  upstream.health_state AS health_state,
  upstream.owner_team AS owner_team,
  upstream.p99_latency_ms AS p99_latency_ms,
  upstream.recent_change AS recent_change
ORDER BY hop_depth ASC`;

export function buildElasticsearchDsl(
  query: string,
  errorCodes: string[],
  domainFilter?: string,
  size = 5,
): EsSearchRequest {
  const shouldClauses: Array<Record<string, unknown>> = [
    {
      multi_match: {
        query,
        fields: ["title^3", "error_codes^5", "summary^2", "body"],
        type: "best_fields",
      },
    },
    {
      match_phrase: {
        body: {
          query,
          slop: 3,
          boost: 2.0,
        },
      },
    },
  ];

  for (const code of errorCodes) {
    shouldClauses.push({
      term: {
        error_codes: {
          value: code,
          boost: 6.0,
        },
      },
    });
  }

  const filterClauses: Array<Record<string, unknown>> = [{ term: { status: "verified" } }];
  if (domainFilter) {
    filterClauses.push({ term: { domain: domainFilter } });
  }

  return {
    size,
    query: {
      bool: {
        should: shouldClauses,
        minimum_should_match: 1,
        filter: filterClauses,
      },
    },
    highlight: {
      pre_tags: ["<mark>"],
      post_tags: ["</mark>"],
      fields: {
        body: { fragment_size: 220, number_of_fragments: 1 },
      },
    },
    aggs: {
      by_severity: {
        terms: { field: "severity", size: 5 },
      },
    },
  };
}

/**
 * Executes the complete 4-modality Hybrid GraphRAG + CDC retrieval pipeline
 * against a single OriginChainDB client (Live Mode or Instant Demo Mode).
 */
export async function runHybridGraphRag(
  client: OriginChainDBClient,
  input: HybridGraphRagInput,
): Promise<HybridGraphRagResult> {
  const wallStarted = performance.now();
  const cleanQuery = input.query.trim();
  if (!cleanQuery) {
    throw new Error("Query string must not be empty.");
  }

  const topK = input.topK ?? 5;
  const rrfK = input.rrfK ?? 60;
  const detectedErrorCodes = extractErrorCodes(cleanQuery);
  const inlineIncidentId = cleanQuery.match(INCIDENT_ID_REGEX)?.[0]?.toUpperCase();

  // Resolve anchor incident hint for SQL `$1` & `$2` positional parameter binding
  const primaryLookupKey =
    input.incidentId?.trim() ||
    inlineIncidentId ||
    detectedErrorCodes[0] ||
    inferClosestIncidentId(cleanQuery);
  const secondaryErrorCode = detectedErrorCodes[0] ?? primaryLookupKey;

  const esDsl = buildElasticsearchDsl(cleanQuery, detectedErrorCodes, input.domainFilter, topK);
  const queryEmbedding = computeDeterministicEmbedding(cleanQuery);
  const vectorFilter: Record<string, unknown> = {
    status: "verified",
    ...(input.domainFilter ? { domain: input.domainFilter } : {}),
  };

  // Run SQL, Elasticsearch BM25 DSL, HNSW Vector topk, and CDC poll in parallel against the single OriginChainDB endpoint
  const [sqlRes, esRes, vecRes, cdcRes] = await Promise.all([
    client.sqlQuery<SqlIncidentContextRow>(SQL_INCIDENT_SLA_QUERY, [
      primaryLookupKey,
      secondaryErrorCode,
    ]),
    client.esSearch<RunbookDocument>("runbooks", esDsl),
    client.vectorSearch("runbooks_vec", {
      query: queryEmbedding,
      k: topK,
      dim: EMBEDDING_DIM,
      metric: "cosine",
      filter: vectorFilter,
      mode: "high_recall",
    }),
    client.cdcChanges({
      slot: "copilot_graphrag_slot",
      models: ["sql", "fulltext", "vector", "graph"],
      limit: 6,
    }),
  ]);

  const resolvedIncidentId =
    sqlRes.data.rows[0]?.incident_id ??
    input.incidentId ??
    inlineIncidentId ??
    ACTIVE_INCIDENTS[0]!.incident_id;

  // Execute 1-to-3 hop Cypher causal blast-radius traversal anchored on the active incident
  const cypherParams = { incidentId: resolvedIncidentId };
  const cypherRes = await client.cypherQuery<CypherBlastRadiusHop>(
    CYPHER_BLAST_RADIUS_QUERY,
    cypherParams,
  );

  // Fusion & causal synthesis
  const fusionStarted = performance.now();
  const hops = cypherRes.data.rows;
  const rootCauseService =
    [...hops].reverse().find((h) => h.health_state === "critical") ??
    hops.at(-1) ??
    null;

  const causalTargetServices = new Set<string>(
    hops
      .filter((h) => h.health_state === "critical" || h.health_state === "degraded")
      .map((h) => h.upstream_service),
  );

  const bm25Items: RankedModalityItem[] = esRes.data.hits.hits.map((h) => ({
    id: h._id,
    score: h._score,
    highlight: h.highlight?.body?.[0],
    source: h._source,
  }));

  const catalogById = new Map(RUNBOOKS.map((r) => [r.id, r]));
  const vectorItems: RankedModalityItem[] = vecRes.data.map((h: VectorHit) => {
    const doc = catalogById.get(h.id);
    return {
      id: h.id,
      score: h.score,
      source: doc ?? {
        id: h.id,
        title: typeof h.metadata?.title === "string" ? h.metadata.title : h.id,
        domain: (h.metadata?.domain as RunbookDocument["domain"]) ?? "consensus",
        severity: (h.metadata?.severity as RunbookDocument["severity"]) ?? "sev2",
        target_service:
          typeof h.metadata?.target_service === "string" ? h.metadata.target_service : "unknown",
      },
    };
  });

  const fusedRanking = reciprocalRankFusion(bm25Items, vectorItems, {
    k: rrfK,
    causalTargetServices,
  });
  const fusionMs = Number(Math.max(0.08, performance.now() - fusionStarted).toFixed(2));
  const totalWallClockMs = Number((performance.now() - wallStarted).toFixed(2));

  const primarySqlRow = sqlRes.data.rows[0];
  const topRunbook = fusedRanking[0] ?? null;

  const headline = rootCauseService
    ? `Root cause isolated ${rootCauseService.hop_depth} hop${rootCauseService.hop_depth === 1 ? "" : "s"} upstream in ${rootCauseService.upstream_service} (${rootCauseService.health_state.toUpperCase()}, p99 ${rootCauseService.p99_latency_ms} ms)`
    : `Retrieved ${fusedRanking.length} fused remediation runbooks for ${resolvedIncidentId}`;

  const slaDirective = primarySqlRow
    ? `${primarySqlRow.account_name} [${primarySqlRow.sla_plan.toUpperCase()} SLA · ${primarySqlRow.response_target_minutes}m target · ${primarySqlRow.compliance_profile}] — ${primarySqlRow.severity.toUpperCase()} incident ${primarySqlRow.incident_id} (${primarySqlRow.error_code})`
    : `No open customer SLA breach matched; operating in proactive diagnostic mode.`;

  const causalChainSummary = hops.length
    ? `${hops[0]!.entry_service} -> ${hops.map((h) => `${h.upstream_service} (${h.health_state})`).join(" -> ")}${rootCauseService?.recent_change ? ` | Trigger: ${rootCauseService.recent_change}` : ""}`
    : "No upstream service degradation detected in 1..3 dependency hops.";

  return {
    mode: client.mode,
    query: cleanQuery,
    detectedErrorCodes,
    resolvedIncidentId,
    latency: {
      sqlMs: sqlRes.trace.latencyMs,
      elasticsearchMs: esRes.trace.latencyMs,
      vectorMs: vecRes.trace.latencyMs,
      cypherMs: cypherRes.trace.latencyMs,
      cdcMs: cdcRes.trace.latencyMs,
      fusionMs,
      totalWallClockMs,
    },
    sql: {
      statement: SQL_INCIDENT_SLA_QUERY,
      params: [primaryLookupKey, secondaryErrorCode],
      rows: sqlRes.data.rows,
    },
    elasticsearch: {
      index: "runbooks",
      dsl: esDsl,
      totalHits: esRes.data.hits.total.value,
      hits: esRes.data.hits.hits.map((h) => ({
        id: h._id,
        score: h._score,
        title: h._source.title ?? h._id,
        severity: h._source.severity ?? "sev2",
        targetService: h._source.target_service ?? "unknown",
        highlight: h.highlight?.body?.[0] ?? h._source.summary ?? "",
      })),
      severityBuckets: esRes.data.aggregations?.by_severity?.buckets ?? [],
    },
    vector: {
      collection: "runbooks_vec",
      dim: EMBEDDING_DIM,
      metric: "cosine",
      filter: vectorFilter,
      hits: vecRes.data.map((h) => {
        const doc = catalogById.get(h.id);
        return {
          id: h.id,
          score: h.score,
          title:
            (typeof h.metadata?.title === "string" ? h.metadata.title : undefined) ??
            doc?.title ??
            h.id,
          domain:
            (typeof h.metadata?.domain === "string" ? h.metadata.domain : undefined) ??
            doc?.domain ??
            "consensus",
          targetService:
            (typeof h.metadata?.target_service === "string"
              ? h.metadata.target_service
              : undefined) ??
            doc?.target_service ??
            "unknown",
        };
      }),
    },
    cypher: {
      statement: CYPHER_BLAST_RADIUS_QUERY,
      params: cypherParams,
      hops,
      rootCauseService,
    },
    cdc: {
      slot: "copilot_graphrag_slot",
      headLsn: cdcRes.data.head_lsn,
      events: cdcRes.data.events,
    },
    fusedRanking,
    copilotSynthesis: {
      headline,
      slaDirective,
      causalChainSummary,
      primaryRunbookId: topRunbook?.id ?? null,
      recommendedActions: topRunbook?.remediationSteps ?? [],
    },
    traces: [sqlRes.trace, esRes.trace, vecRes.trace, cypherRes.trace, cdcRes.trace],
  };
}

function inferClosestIncidentId(query: string): string {
  const qVec = computeDeterministicEmbedding(query);
  let bestId = ACTIVE_INCIDENTS[0]!.incident_id;
  let bestScore = -1;
  for (const inc of ACTIVE_INCIDENTS) {
    const incVec = computeDeterministicEmbedding(
      `${inc.error_code} ${inc.entry_service} ${inc.symptom_summary}`,
    );
    let dot = 0;
    for (let i = 0; i < EMBEDDING_DIM; i++) {
      dot += (qVec[i] ?? 0) * (incVec[i] ?? 0);
    }
    if (dot > bestScore) {
      bestScore = dot;
      bestId = inc.incident_id;
    }
  }
  return bestId;
}
