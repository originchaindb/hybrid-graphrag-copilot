/**
 * Terminal 4-Modality Hybrid GraphRAG Execution Trace (`npm run demo`).
 * Runs in Instant Demo Mode out of the box (zero config) or Live Mode when
 * `OC_URL` and `OC_TOKEN` are set in the environment.
 */

import { OriginChainDBClient } from "./client";
import { COPILOT_PRESETS } from "./dataset";
import { runHybridGraphRag } from "./hybrid-graphrag";

const ANSI = {
  reset: "\x1b[0m",
  bold: "\x1b[1m",
  dim: "\x1b[2m",
  cyan: "\x1b[36m",
  green: "\x1b[32m",
  yellow: "\x1b[33m",
  magenta: "\x1b[35m",
  blue: "\x1b[34m",
  red: "\x1b[31m",
};

function line(char = "─", len = 86): string {
  return char.repeat(len);
}

function stripMarkTags(html: string): string {
  return html.replace(/<mark>/g, `${ANSI.yellow}${ANSI.bold}`).replace(/<\/mark>/g, ANSI.reset);
}

export async function runCliDemo(customQuery?: string): Promise<string> {
  const client = OriginChainDBClient.fromEnv();
  const preset = COPILOT_PRESETS[0]!;
  const query = customQuery?.trim() || preset.query;

  const result = await runHybridGraphRag(client, {
    query,
    incidentId: customQuery ? undefined : preset.incidentId,
    topK: 4,
    rrfK: 60,
  });

  const out: string[] = [];
  out.push(`${ANSI.cyan}${ANSI.bold}╔${line("═", 86)}╗${ANSI.reset}`);
  out.push(
    `${ANSI.cyan}${ANSI.bold}║  OriginChainDB Hybrid GraphRAG Copilot — 4 Databases Replaced by 1 Unified Engine    ║${ANSI.reset}`,
  );
  out.push(`${ANSI.cyan}${ANSI.bold}╚${line("═", 86)}╝${ANSI.reset}`);
  out.push(
    `  ${ANSI.bold}Execution Mode:${ANSI.reset} ${
      result.mode === "live"
        ? `${ANSI.green}LIVE OriginChainDB (${client.url})${ANSI.reset}`
        : `${ANSI.yellow}INSTANT DEMO MODE (set OC_URL + OC_TOKEN for Live Mode)${ANSI.reset}`
    }`,
  );
  out.push(`  ${ANSI.bold}Query:${ANSI.reset}          "${result.query}"`);
  out.push(
    `  ${ANSI.bold}Wall Latency:${ANSI.reset}   ${result.latency.totalWallClockMs} ms (SQL ${result.latency.sqlMs} ms | ES ${result.latency.elasticsearchMs} ms | HNSW ${result.latency.vectorMs} ms | Cypher ${result.latency.cypherMs} ms | CDC ${result.latency.cdcMs} ms)`,
  );
  out.push("");

  // 1. SQL Relational
  out.push(`${ANSI.blue}${ANSI.bold}[1/5] SQL Relational Filter (POST $OC_URL/sql)${ANSI.reset}`);
  out.push(`${ANSI.dim}  Params: ${JSON.stringify(result.sql.params)}${ANSI.reset}`);
  for (const row of result.sql.rows) {
    out.push(
      `  -> ${ANSI.bold}${row.incident_id}${ANSI.reset} | ${row.account_name} | SLA: ${ANSI.green}${row.sla_plan.toUpperCase()}${ANSI.reset} (${row.response_target_minutes}m target) | Error: ${ANSI.red}${row.error_code}${ANSI.reset} | Entry: ${row.entry_service}`,
    );
  }
  out.push("");

  // 2. Elasticsearch BM25 DSL
  out.push(
    `${ANSI.yellow}${ANSI.bold}[2/5] Elasticsearch-Compatible BM25 DSL (POST $OC_URL/es/runbooks/_search)${ANSI.reset}`,
  );
  const buckets = result.elasticsearch.severityBuckets
    .map((b) => `${b.key}:${b.doc_count}`)
    .join(", ");
  out.push(
    `${ANSI.dim}  Total Hits: ${result.elasticsearch.totalHits} | Severity Aggregations: [${buckets}]${ANSI.reset}`,
  );
  result.elasticsearch.hits.forEach((hit, idx) => {
    out.push(
      `  #${idx + 1} [BM25=${hit.score.toFixed(2)}] ${ANSI.bold}${hit.id}${ANSI.reset} (${hit.targetService}) — ${hit.title}`,
    );
    if (hit.highlight) {
      out.push(`     ${ANSI.dim}Snippet:${ANSI.reset} ${stripMarkTags(hit.highlight.slice(0, 140))}...`);
    }
  });
  out.push("");

  // 3. HNSW Vector Search
  out.push(
    `${ANSI.magenta}${ANSI.bold}[3/5] HNSW Vector Similarity Search (POST $OC_URL/vector/runbooks_vec/topk)${ANSI.reset}`,
  );
  out.push(
    `${ANSI.dim}  dim=${result.vector.dim} | metric=${result.vector.metric} | mode=high_recall | filter=${JSON.stringify(result.vector.filter)}${ANSI.reset}`,
  );
  result.vector.hits.forEach((hit, idx) => {
    out.push(
      `  #${idx + 1} [cosine=${hit.score.toFixed(4)}] ${ANSI.bold}${hit.id}${ANSI.reset} (${hit.domain} -> ${hit.targetService})`,
    );
  });
  out.push("");

  // 4. Cypher Graph Traversal
  out.push(
    `${ANSI.green}${ANSI.bold}[4/5] Cypher 1..3-Hop Blast-Radius Traversal (POST $OC_URL/cypher)${ANSI.reset}`,
  );
  out.push(`${ANSI.dim}  Params: ${JSON.stringify(result.cypher.params)}${ANSI.reset}`);
  for (const hop of result.cypher.hops) {
    const stateColor = hop.health_state === "critical" ? ANSI.red : ANSI.yellow;
    out.push(
      `  Hop ${hop.hop_depth}: ${hop.entry_service} -> ${ANSI.bold}${hop.upstream_service}${ANSI.reset} [${stateColor}${hop.health_state.toUpperCase()}${ANSI.reset} · p99 ${hop.p99_latency_ms} ms · ${hop.owner_team}]`,
    );
    out.push(`         ${ANSI.dim}Change: ${hop.recent_change}${ANSI.reset}`);
  }
  out.push("");

  // 5. RRF Fusion + Multi-Model CDC
  out.push(
    `${ANSI.cyan}${ANSI.bold}[5/5] Reciprocal Rank Fusion (k=60) + Graph Context Synthesis + WAL CDC${ANSI.reset}`,
  );
  result.fusedRanking.slice(0, 3).forEach((doc, idx) => {
    out.push(
      `  RRF #${idx + 1} [score=${doc.rrfScore.toFixed(6)}] ${ANSI.bold}${doc.id}${ANSI.reset} | BM25=${doc.bm25Rank ? `#${doc.bm25Rank}` : "-"} | HNSW=${doc.vectorRank ? `#${doc.vectorRank}` : "-"} | CausalGraph=${doc.graphBoostApplied ? "BOOSTED" : "-"}`,
    );
  });
  out.push(
    `  ${ANSI.dim}CDC Slot (${result.cdc.slot} @ head LSN ${result.cdc.headLsn}): ${result.cdc.events.length} multi-model WAL frames (${Array.from(new Set(result.cdc.events.map((e) => e.model))).join(", ")})${ANSI.reset}`,
  );
  out.push(line("─", 88));
  out.push(`  ${ANSI.bold}${ANSI.green}Synthesis:${ANSI.reset} ${result.copilotSynthesis.headline}`);
  out.push(`  ${ANSI.bold}SLA Scope:${ANSI.reset} ${result.copilotSynthesis.slaDirective}`);
  out.push(`  ${ANSI.bold}Blast Path:${ANSI.reset} ${result.copilotSynthesis.causalChainSummary}`);
  result.copilotSynthesis.recommendedActions.forEach((step, idx) => {
    out.push(`    ${idx + 1}. ${step}`);
  });
  out.push(line("─", 88));

  return out.join("\n");
}

const isDirectExecution =
  typeof process !== "undefined" &&
  Array.isArray(process.argv) &&
  process.argv[1]?.endsWith("cli-demo.ts");

if (isDirectExecution) {
  const cliArgQuery = process.argv.slice(2).join(" ").trim() || undefined;
  runCliDemo(cliArgQuery)
    .then((report) => {
      console.log(report);
    })
    .catch((err) => {
      console.error("[OriginChainDB Demo] Execution failed:", err);
      process.exit(1);
    });
}
