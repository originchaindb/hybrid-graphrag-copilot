"use client";

import React, { useEffect, useState } from "react";
import type { CdcEvent } from "@/engine/client";
import type { CopilotPreset } from "@/engine/dataset";
import type { HybridGraphRagResult } from "@/engine/hybrid-graphrag";

interface CopilotDashboardProps {
  initialResult: HybridGraphRagResult;
  presets: ReadonlyArray<CopilotPreset>;
}

function renderHighlightedHtml(snippet: string): React.ReactNode {
  const parts = snippet.split(/(<mark>.*?<\/mark>)/g);
  return parts.map((part, idx) => {
    if (part.startsWith("<mark>") && part.endsWith("</mark>")) {
      return <mark key={idx}>{part.slice(6, -7)}</mark>;
    }
    return <React.Fragment key={idx}>{part}</React.Fragment>;
  });
}

export function CopilotDashboard({ initialResult, presets }: CopilotDashboardProps) {
  const [result, setResult] = useState<HybridGraphRagResult>(initialResult);
  const [query, setQuery] = useState<string>(initialResult.query);
  const [selectedPresetId, setSelectedPresetId] = useState<string>(presets[0]?.id ?? "");
  const [domainFilter, setDomainFilter] = useState<string>("");
  const [loading, setLoading] = useState<boolean>(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [cdcEvents, setCdcEvents] = useState<CdcEvent[]>(initialResult.cdc.events);
  const [cdcStreaming, setCdcStreaming] = useState<boolean>(true);

  useEffect(() => {
    if (!cdcStreaming || typeof EventSource === "undefined") return;
    const es = new EventSource("/api/cdc");
    const onChange = (ev: MessageEvent) => {
      try {
        const parsed = JSON.parse(ev.data) as CdcEvent;
        setCdcEvents((prev) => [parsed, ...prev.filter((item) => item.cursor !== parsed.cursor)].slice(0, 8));
      } catch {
        // Ignore malformed frame
      }
    };
    es.addEventListener("change", onChange as EventListener);
    return () => {
      es.removeEventListener("change", onChange as EventListener);
      es.close();
    };
  }, [cdcStreaming]);

  async function executePipeline(opts: {
    nextQuery: string;
    incidentId?: string;
    nextDomain?: string;
  }) {
    setLoading(true);
    setErrorMsg(null);
    try {
      const res = await fetch("/api/copilot", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          query: opts.nextQuery,
          incidentId: opts.incidentId,
          domainFilter: opts.nextDomain || undefined,
          topK: 4,
        }),
      });
      const payload = (await res.json()) as HybridGraphRagResult & { error?: string };
      if (!res.ok || payload.error) {
        throw new Error(payload.error ?? `Request failed (${res.status})`);
      }
      setResult(payload);
      setCdcEvents((prev) => {
        const merged = [...payload.cdc.events, ...prev];
        const seen = new Set<string>();
        return merged
          .filter((item) => {
            if (seen.has(item.cursor)) return false;
            seen.add(item.cursor);
            return true;
          })
          .slice(0, 8);
      });
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Failed to run Hybrid GraphRAG query");
    } finally {
      setLoading(false);
    }
  }

  function handlePresetClick(preset: CopilotPreset) {
    setSelectedPresetId(preset.id);
    setQuery(preset.query);
    void executePipeline({
      nextQuery: preset.query,
      incidentId: preset.incidentId,
      nextDomain: domainFilter,
    });
  }

  function handleFormSubmit(e: React.FormEvent) {
    e.preventDefault();
    if (!query.trim()) return;
    const matchedPreset = presets.find((p) => p.query === query.trim());
    setSelectedPresetId(matchedPreset?.id ?? "");
    void executePipeline({
      nextQuery: query.trim(),
      incidentId: matchedPreset?.incidentId,
      nextDomain: domainFilter,
    });
  }

  return (
    <main className="shell">
      {/* Top Bar */}
      <header className="topbar">
        <div className="brand-group">
          <div className="brand-eyebrow">
            <span>OriginChainDB Flagship Reference Architecture</span>
          </div>
          <h1 className="brand-title">Hybrid GraphRAG Incident Copilot</h1>
          <p className="brand-subtitle">
            SQL + Elasticsearch BM25 DSL + HNSW Vectors + Cypher Graph + WAL CDC in 1 ACID Engine
          </p>
        </div>

        <div className="topbar-meta">
          <span className={`pill ${result.mode === "live" ? "pill-live" : "pill-demo"}`}>
            <span className="dot" />
            {result.mode === "live" ? "Live OriginChainDB Connected" : "Instant Demo Mode"}
          </span>
          <span className="pill">
            4-Modality Wall Time: {result.latency.totalWallClockMs} ms
          </span>
          <a
            className="nav-btn"
            href="https://originchaindb.com/docs/"
            target="_blank"
            rel="noreferrer"
          >
            Docs
          </a>
          <a
            className="nav-btn"
            href="https://originchaindb.com/playground/"
            target="_blank"
            rel="noreferrer"
          >
            Live Playground
          </a>
        </div>
      </header>

      {/* Query Bar & Presets */}
      <section className="query-panel">
        <div className="presets-row">
          <span className="presets-label">Incident Presets:</span>
          {presets.map((preset) => (
            <button
              key={preset.id}
              type="button"
              onClick={() => handlePresetClick(preset)}
              className={`preset-chip ${selectedPresetId === preset.id ? "preset-chip-active" : ""}`}
            >
              <span>{preset.label}</span>
              <span className="preset-code">{preset.badge}</span>
            </button>
          ))}
        </div>

        <form className="query-form" onSubmit={handleFormSubmit}>
          <input
            type="text"
            className="query-input"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="Describe an incident symptom, error code (ERR_RAFT_QUORUM_429, PG_LOCK_TIMEOUT), or service anomaly..."
            aria-label="Incident diagnostic query"
          />
          <select
            className="domain-select"
            value={domainFilter}
            onChange={(e) => {
              const nextDomain = e.target.value;
              setDomainFilter(nextDomain);
              void executePipeline({
                nextQuery: query,
                incidentId: presets.find((p) => p.id === selectedPresetId)?.incidentId,
                nextDomain,
              });
            }}
            aria-label="Metadata filter pushdown"
          >
            <option value="">Filter Pushdown: All Domains</option>
            <option value="consensus">Domain: consensus</option>
            <option value="transactions">Domain: transactions</option>
            <option value="vector">Domain: vector</option>
            <option value="streaming">Domain: streaming</option>
          </select>
          <button type="submit" className="run-btn" disabled={loading}>
            {loading ? "Executing 4 Modalities..." : "Run Hybrid GraphRAG"}
          </button>
        </form>

        {errorMsg && (
          <div style={{ color: "var(--accent-rose)", fontSize: "0.84rem" }}>
            Error: {errorMsg}
          </div>
        )}
      </section>

      {/* Fused GraphRAG Context + Live Multi-Model CDC Stream */}
      <section className="synthesis-grid">
        <div className="card card-synthesis">
          <div className="card-header">
            <div className="card-title-group">
              <span className="modality-tag tag-rrf">RRF + GraphRAG Synthesis</span>
              <h2 className="card-title">Unified Incident Diagnosis &amp; Ranked Runbooks</h2>
            </div>
            <div className="door-meta">
              <span>RRF(k=60)</span>
              <span className="latency-badge">{result.latency.fusionMs} ms</span>
            </div>
          </div>

          <div className="synthesis-headline">{result.copilotSynthesis.headline}</div>

          <div className="synthesis-meta">
            <div>
              <strong>SQL SLA Guardrail:</strong> {result.copilotSynthesis.slaDirective}
            </div>
            <div>
              <strong>Cypher Causal Path:</strong> {result.copilotSynthesis.causalChainSummary}
            </div>
          </div>

          {result.copilotSynthesis.recommendedActions.length > 0 && (
            <ol className="action-list">
              {result.copilotSynthesis.recommendedActions.map((step, i) => (
                <li key={i}>{step}</li>
              ))}
            </ol>
          )}

          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Rank</th>
                  <th>Runbook</th>
                  <th>Target Service</th>
                  <th>BM25</th>
                  <th>HNSW</th>
                  <th>Graph Causal</th>
                  <th>Fused RRF</th>
                </tr>
              </thead>
              <tbody>
                {result.fusedRanking.map((doc, idx) => (
                  <tr key={doc.id}>
                    <td className="mono">#{idx + 1}</td>
                    <td>
                      <div style={{ fontWeight: 600 }}>{doc.id}</div>
                      <div style={{ fontSize: "0.74rem", color: "var(--text-secondary)" }}>
                        {doc.title}
                      </div>
                    </td>
                    <td className="mono">{doc.targetService}</td>
                    <td className="mono">
                      {doc.bm25Rank ? `#${doc.bm25Rank} (${doc.bm25Score?.toFixed(1)})` : "—"}
                    </td>
                    <td className="mono">
                      {doc.vectorRank ? `#${doc.vectorRank} (${doc.vectorScore?.toFixed(3)})` : "—"}
                    </td>
                    <td className="mono" style={{ color: doc.graphBoostApplied ? "var(--accent-emerald)" : "var(--text-muted)" }}>
                      {doc.graphBoostApplied ? "+CAUSAL" : "—"}
                    </td>
                    <td className="mono" style={{ color: "var(--accent-cyan)", fontWeight: 700 }}>
                      {doc.rrfScore.toFixed(5)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        {/* Live Multi-Model WAL CDC Feed */}
        <div className="card">
          <div className="card-header">
            <div className="card-title-group">
              <span className="modality-tag tag-rrf">WAL CDC Stream</span>
              <h2 className="card-title">Live Multi-Model CDC Feed</h2>
            </div>
            <div className="door-meta">
              <span>GET /cdc/stream</span>
              <button
                type="button"
                className="toggle-btn"
                onClick={() => setCdcStreaming((s) => !s)}
              >
                {cdcStreaming ? "Pause SSE" : "Resume SSE"}
              </button>
            </div>
          </div>

          <p style={{ fontSize: "0.78rem", color: "var(--text-secondary)" }}>
            Slot <span className="mono">{result.cdc.slot}</span> emits LSN-ordered changes across{" "}
            <span className="mono">sql</span>, <span className="mono">fulltext</span>,{" "}
            <span className="mono">vector</span>, and <span className="mono">graph</span> from one
            WAL — zero external Kafka/Debezium sync connectors.
          </p>

          <div className="cdc-list">
            {cdcEvents.map((ev) => (
              <div key={ev.cursor} className="cdc-item">
                <div className="cdc-item-top">
                  <span
                    className={`modality-tag ${
                      ev.model === "sql"
                        ? "tag-sql"
                        : ev.model === "fulltext"
                          ? "tag-es"
                          : ev.model === "vector"
                            ? "tag-vec"
                            : "tag-cypher"
                    }`}
                  >
                    {ev.model}
                  </span>
                  <span style={{ color: "var(--text-muted)" }}>
                    LSN {ev.lsn} · {ev.op.toUpperCase()}
                  </span>
                </div>
                <div className="mono" style={{ fontSize: "0.75rem", color: "var(--text-primary)" }}>
                  {ev.collection} :: {String(ev.record_id)}
                </div>
                <div className="mono" style={{ fontSize: "0.69rem", color: "var(--text-muted)" }}>
                  cursor={ev.cursor} {ev.tx_id ? `· tx=${ev.tx_id}` : ""}
                </div>
              </div>
            ))}
          </div>
        </div>
      </section>

      {/* 4-Quadrant Live Modality Inspection Grid */}
      <section className="quadrant-grid">
        {/* Quadrant 1: SQL Relational */}
        <article className="card">
          <div className="card-header">
            <div className="card-title-group">
              <span className="modality-tag tag-sql">1 · SQL Relational</span>
              <h3 className="card-title">Transactional SLA &amp; Incident State</h3>
            </div>
            <div className="door-meta">
              <span>POST /sql</span>
              <span className="latency-badge">{result.latency.sqlMs} ms</span>
            </div>
          </div>

          <pre className="code-block">
            {`${result.sql.statement}\n-- Bound positional params: ${JSON.stringify(result.sql.params)}`}
          </pre>

          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Incident</th>
                  <th>Account</th>
                  <th>SLA Plan</th>
                  <th>Target</th>
                  <th>Error Code</th>
                  <th>Entry Service</th>
                </tr>
              </thead>
              <tbody>
                {result.sql.rows.map((row) => (
                  <tr key={row.incident_id}>
                    <td className="mono" style={{ fontWeight: 700 }}>{row.incident_id}</td>
                    <td>{row.account_name}</td>
                    <td className="mono">{row.sla_plan}</td>
                    <td className="mono">{row.response_target_minutes}m</td>
                    <td className="mono" style={{ color: "var(--accent-rose)" }}>{row.error_code}</td>
                    <td className="mono">{row.entry_service}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </article>

        {/* Quadrant 2: Elasticsearch BM25 DSL */}
        <article className="card">
          <div className="card-header">
            <div className="card-title-group">
              <span className="modality-tag tag-es">2 · Elasticsearch DSL</span>
              <h3 className="card-title">BM25 Lexical Boost, Highlights &amp; Aggs</h3>
            </div>
            <div className="door-meta">
              <span>POST /es/runbooks/_search</span>
              <span className="latency-badge">{result.latency.elasticsearchMs} ms</span>
            </div>
          </div>

          <pre className="code-block">{JSON.stringify(result.elasticsearch.dsl, null, 2)}</pre>

          <div style={{ display: "flex", gap: "0.45rem", flexWrap: "wrap", fontSize: "0.74rem" }}>
            <span style={{ color: "var(--text-muted)" }}>Severity Buckets:</span>
            {result.elasticsearch.severityBuckets.map((b) => (
              <span key={b.key} className="pill" style={{ padding: "0.12rem 0.5rem", fontSize: "0.71rem" }}>
                {b.key}: {b.doc_count}
              </span>
            ))}
          </div>

          <div className="hit-list">
            {result.elasticsearch.hits.map((hit) => (
              <div key={hit.id} className="hit-card">
                <div className="hit-card-top">
                  <span className="hit-title">{hit.title}</span>
                  <span className="mono" style={{ fontSize: "0.73rem", color: "var(--accent-amber)" }}>
                    BM25 {hit.score.toFixed(2)}
                  </span>
                </div>
                <div className="hit-snippet">{renderHighlightedHtml(hit.highlight)}</div>
              </div>
            ))}
          </div>
        </article>

        {/* Quadrant 3: HNSW Vector Search */}
        <article className="card">
          <div className="card-header">
            <div className="card-title-group">
              <span className="modality-tag tag-vec">3 · HNSW Vectors</span>
              <h3 className="card-title">Dense Cosine ANN + Filter Pushdown</h3>
            </div>
            <div className="door-meta">
              <span>POST /vector/runbooks_vec/topk</span>
              <span className="latency-badge">{result.latency.vectorMs} ms</span>
            </div>
          </div>

          <pre className="code-block">
            {JSON.stringify(
              {
                k: result.vector.hits.length || 4,
                dim: result.vector.dim,
                metric: result.vector.metric,
                mode: "high_recall",
                filter: result.vector.filter,
                query: "[16-dim L2-normalized semantic vector]",
              },
              null,
              2,
            )}
          </pre>

          <div className="hit-list">
            {result.vector.hits.map((hit) => (
              <div key={hit.id} className="hit-card">
                <div className="hit-card-top">
                  <span className="hit-title">{hit.title}</span>
                  <span className="mono" style={{ fontSize: "0.73rem", color: "var(--accent-violet)" }}>
                    cos {hit.score.toFixed(4)}
                  </span>
                </div>
                <div className="score-bar-track">
                  <div
                    className="score-bar-fill"
                    style={{ width: `${Math.max(12, Math.min(100, Math.round(hit.score * 100)))}%` }}
                  />
                </div>
                <div className="mono" style={{ fontSize: "0.71rem", color: "var(--text-muted)" }}>
                  id={hit.id} · domain={hit.domain} · target={hit.targetService}
                </div>
              </div>
            ))}
          </div>
        </article>

        {/* Quadrant 4: Cypher Graph Traversal */}
        <article className="card">
          <div className="card-header">
            <div className="card-title-group">
              <span className="modality-tag tag-cypher">4 · Cypher Graph</span>
              <h3 className="card-title">1..3-Hop Blast-Radius &amp; Root Cause</h3>
            </div>
            <div className="door-meta">
              <span>POST /cypher</span>
              <span className="latency-badge">{result.latency.cypherMs} ms</span>
            </div>
          </div>

          <pre className="code-block">
            {`${result.cypher.statement}\n// Named params: ${JSON.stringify(result.cypher.params)}`}
          </pre>

          <div className="hop-chain">
            {result.cypher.hops.map((hop) => (
              <div
                key={`${hop.hop_depth}-${hop.upstream_service}`}
                className={`hop-node ${hop.health_state === "critical" ? "hop-node-critical" : ""}`}
              >
                <div className="hit-card-top">
                  <span className="mono" style={{ fontSize: "0.8rem", fontWeight: 700 }}>
                    Hop {hop.hop_depth}: {hop.entry_service} → {hop.upstream_service}
                  </span>
                  <span
                    className={`state-badge ${
                      hop.health_state === "critical" ? "state-critical" : "state-degraded"
                    }`}
                  >
                    {hop.health_state} · p99 {hop.p99_latency_ms} ms
                  </span>
                </div>
                <div style={{ fontSize: "0.77rem", color: "var(--text-secondary)" }}>
                  {hop.recent_change}
                </div>
                <div className="mono" style={{ fontSize: "0.7rem", color: "var(--text-muted)" }}>
                  layer={hop.upstream_layer} · owner={hop.owner_team}
                </div>
              </div>
            ))}
          </div>
        </article>
      </section>

      {/* Side-by-Side Architecture Simplification Card */}
      <section className="card">
        <div className="card-header">
          <div className="card-title-group">
            <span className="modality-tag tag-rrf">Architecture Simplification</span>
            <h2 className="card-title">
              4 Stitched Databases + Sync Pipelines vs. 1 OriginChainDB Instance
            </h2>
          </div>
        </div>

        <div className="arch-compare">
          <div className="arch-col arch-col-legacy">
            <h3 style={{ fontSize: "0.95rem", color: "var(--accent-rose)" }}>
              Legacy Stack: 4 Stitched Databases + CDC Kafka Glue
            </h3>
            <ul className="arch-list">
              <li>
                <strong>PostgreSQL</strong> for transactional customer SLAs &amp; incident rows
              </li>
              <li>
                <strong>Elasticsearch</strong> cluster for BM25 keyword boost, phrases &amp; aggregations
              </li>
              <li>
                <strong>Dedicated Vector DB</strong> for HNSW semantic embeddings &amp; metadata filters
              </li>
              <li>
                <strong>Neo4j</strong> cluster for multi-hop Cypher service dependency traversals
              </li>
              <li>
                <strong>Debezium + Kafka Workers</strong> to fan out writes across 4 storage engines (eventual consistency drift, partial index lag, 4 auth models, 4 backup schedules)
              </li>
            </ul>
          </div>

          <div className="arch-col arch-col-unified">
            <h3 style={{ fontSize: "0.95rem", color: "var(--accent-cyan)" }}>
              Unified Stack: 1 OriginChainDB Instance (OC_URL + OC_TOKEN)
            </h3>
            <ul className="arch-list">
              <li>
                <strong>Single HTTPS Endpoint &amp; Bearer Token:</strong>{" "}
                <span className="mono">/sql</span>, <span className="mono">/es/*</span>,{" "}
                <span className="mono">/vector/*</span>, <span className="mono">/cypher</span>, and{" "}
                <span className="mono">/cdc/*</span> served by one database engine
              </li>
              <li>
                <strong>Shared WAL &amp; Unified Access Governance:</strong> One RBAC/row-policy boundary, one backup/PITR timeline, zero cross-system drift
              </li>
              <li>
                <strong>Filter Pushdown + RRF in Milliseconds:</strong> Lexical BM25, dense HNSW ANN, SQL joins, and 1..3-hop Cypher execute side-by-side
              </li>
              <li>
                <strong>Native Multi-Model CDC:</strong> Durable replication slots stream{" "}
                <span className="mono">sql</span>, <span className="mono">fulltext</span>,{" "}
                <span className="mono">vector</span>, and <span className="mono">graph</span> mutations over SSE
              </li>
            </ul>
          </div>
        </div>
      </section>
    </main>
  );
}
