import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { readdirSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { GET as getCopilotApi, POST as postCopilotApi } from "@/app/api/copilot/route";
import { GET as getCdcSseApi } from "@/app/api/cdc/route";
import {
  OriginChainDBClient,
  validateOriginChainDBToken,
  validateOriginChainDBUrl,
} from "@/engine/client";
import { runCliDemo } from "@/engine/cli-demo";
import { COPILOT_PRESETS, EMBEDDING_DIM } from "@/engine/dataset";
import {
  extractErrorCodes,
  reciprocalRankFusion,
  runHybridGraphRag,
} from "@/engine/hybrid-graphrag";
import { seedOriginChainDB } from "@/engine/seed";

interface RecordedRequest {
  method: string;
  url: string;
  headers: IncomingMessage["headers"];
  body: unknown;
}

async function withMockOriginChainDBServer(
  handler: (req: RecordedRequest, res: ServerResponse) => void,
  fn: (baseOcUrl: string, requests: RecordedRequest[]) => Promise<void>,
): Promise<void> {
  const requests: RecordedRequest[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8");
      let parsed: unknown = undefined;
      if (raw) {
        try {
          parsed = JSON.parse(raw);
        } catch {
          parsed = raw;
        }
      }
      const rec: RecordedRequest = {
        method: req.method ?? "GET",
        url: req.url ?? "/",
        headers: req.headers,
        body: parsed,
      };
      requests.push(rec);
      handler(rec, res);
    });
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const addr = server.address();
  if (!addr || typeof addr === "string") {
    server.close();
    throw new Error("Failed to bind ephemeral loopback port");
  }
  const ocUrl = `http://127.0.0.1:${addr.port}/v1/tenants/01jga0test0000000000000000`;
  try {
    await fn(ocUrl, requests);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

describe("Reciprocal Rank Fusion (RRF) & Error Code Extraction", () => {
  it("computes exact 1 / (k + rank) scores and applies Cypher causal boost", () => {
    const bm25 = [
      { id: "rb-raft-quorum-429", score: 18.4 },
      { id: "rb-raft-leader-stepdown", score: 9.1 },
    ];
    const hnsw = [
      { id: "rb-raft-leader-stepdown", score: 0.91 },
      { id: "rb-raft-quorum-429", score: 0.89 },
      { id: "rb-cdc-slot-lag", score: 0.44 },
    ];

    const fused = reciprocalRankFusion(bm25, hnsw, {
      k: 60,
      causalTargetServices: new Set(["wal-fsync-journal"]),
      causalBonus: 0.005,
    });

    expect(fused).toHaveLength(3);
    // rb-raft-quorum-429: BM25 rank 1 -> 1/61, HNSW rank 2 -> 1/62, plus causal boost 0.005 (target_service = wal-fsync-journal)
    const expectedTop = Number((1 / 61 + 1 / 62 + 0.005).toFixed(6));
    expect(fused[0]!.id).toBe("rb-raft-quorum-429");
    expect(fused[0]!.rrfScore).toBe(expectedTop);
    expect(fused[0]!.graphBoostApplied).toBe(true);
    expect(fused[0]!.matchedModalities).toEqual(["bm25", "hnsw", "cypher_causal"]);

    // rb-raft-leader-stepdown: BM25 rank 2 -> 1/62, HNSW rank 1 -> 1/61, no causal boost
    const expectedSecond = Number((1 / 62 + 1 / 61).toFixed(6));
    expect(fused[1]!.id).toBe("rb-raft-leader-stepdown");
    expect(fused[1]!.rrfScore).toBe(expectedSecond);
    expect(fused[1]!.graphBoostApplied).toBe(false);

    // rb-cdc-slot-lag: HNSW rank 3 only -> 1/63
    expect(fused[2]!.id).toBe("rb-cdc-slot-lag");
    expect(fused[2]!.bm25Rank).toBeNull();
    expect(fused[2]!.vectorRank).toBe(3);
    expect(fused[2]!.rrfScore).toBe(Number((1 / 63).toFixed(6)));
  });

  it("extracts canonical OriginChainDB & operational error codes from free-text queries", () => {
    const codes = extractErrorCodes(
      "Seeing err_raft_quorum_429 alongside PG_LOCK_TIMEOUT and ERR_RAFT_QUORUM_429",
    );
    expect(codes).toEqual(["ERR_RAFT_QUORUM_429", "PG_LOCK_TIMEOUT"]);
  });
});

describe("OriginChainDB Connection Contract Validation", () => {
  it("enforces HTTPS except on loopback and rejects malformed addresses or tokens", () => {
    expect(
      validateOriginChainDBUrl("https://db.example.com/v1/tenants/01jga0test0000000000000000/"),
    ).toBe("https://db.example.com/v1/tenants/01jga0test0000000000000000");

    expect(validateOriginChainDBUrl("http://127.0.0.1:8080/v1/tenants/t1")).toBe(
      "http://127.0.0.1:8080/v1/tenants/t1",
    );

    expect(() => validateOriginChainDBUrl("http://db.example.com/v1/tenants/t1")).toThrow(
      /https:\/\//,
    );
    expect(() =>
      validateOriginChainDBUrl("https://user:secret@db.example.com/v1/tenants/t1"),
    ).toThrow(/username or password/);
    expect(() =>
      validateOriginChainDBUrl("https://db.example.com/v1/tenants/t1?foo=bar"),
    ).toThrow(/query/);
    expect(() => validateOriginChainDBToken("bad token with spaces")).toThrow(/printable ASCII/);
  });

  it("falls back cleanly to Instant Demo Mode when OC_URL / OC_TOKEN are unset", () => {
    const demoClient = OriginChainDBClient.fromEnv({ env: {} });
    expect(demoClient.mode).toBe("demo");

    const liveClient = OriginChainDBClient.fromEnv({
      env: {
        OC_URL: "https://db.example.com/v1/tenants/01jga0test0000000000000000",
        OC_TOKEN: "oc_tok_live_sample_123",
      },
    });
    expect(liveClient.mode).toBe("live");
  });
});

describe("Instant Demo Mode — Full 4-Modality Pipeline & CLI Showcase", () => {
  it("executes all 4 enterprise incident presets and isolates the exact multi-hop root cause", async () => {
    const client = new OriginChainDBClient({ mode: "demo" });
    const expectedRootCauses: Record<string, string> = {
      "INC-4821": "wal-fsync-journal",
      "INC-4835": "mvcc-lock-manager",
      "INC-4849": "hnsw-ann-shard",
      "INC-4862": "wal-segment-reader",
    };

    for (const preset of COPILOT_PRESETS) {
      const res = await runHybridGraphRag(client, {
        query: preset.query,
        incidentId: preset.incidentId,
        topK: 4,
      });

      expect(res.mode).toBe("demo");
      expect(res.resolvedIncidentId).toBe(preset.incidentId);
      expect(res.sql.rows.length).toBeGreaterThan(0);
      expect(res.elasticsearch.hits.length).toBeGreaterThan(0);
      expect(res.vector.hits.length).toBeGreaterThan(0);
      expect(res.cypher.rootCauseService?.upstream_service).toBe(
        expectedRootCauses[preset.incidentId],
      );
      expect(res.fusedRanking.length).toBeGreaterThan(0);
      expect(res.cdc.events.length).toBeGreaterThan(0);
      expect(res.traces.map((t) => t.path)).toEqual([
        "/sql",
        "/es/runbooks/_search",
        "/vector/runbooks_vec/topk",
        "/cypher",
        "/cdc/changes?slot=copilot_graphrag_slot&models=sql%2Cfulltext%2Cvector%2Cgraph&limit=6",
      ]);
    }
  });

  it("applies metadata filter pushdown on HNSW vector and Elasticsearch queries", async () => {
    const client = new OriginChainDBClient({ mode: "demo" });
    const res = await runHybridGraphRag(client, {
      query: "high latency saturation during semantic search under narrow filters",
      domainFilter: "vector",
      topK: 4,
    });

    expect(res.vector.filter).toEqual({ status: "verified", domain: "vector" });
    expect(res.vector.hits.every((h) => h.domain === "vector")).toBe(true);
    expect(res.fusedRanking[0]!.id).toBe("rb-hnsw-filtered-recall");
  });

  it("renders the formatted CLI 4-modality execution trace without errors", async () => {
    const output = await runCliDemo();
    expect(output).toContain("OriginChainDB Hybrid GraphRAG Copilot");
    expect(output).toContain("POST $OC_URL/sql");
    expect(output).toContain("POST $OC_URL/es/runbooks/_search");
    expect(output).toContain("POST $OC_URL/vector/runbooks_vec/topk");
    expect(output).toContain("POST $OC_URL/cypher");
    expect(output).toContain("wal-fsync-journal");
  });

  it("serves Next.js App Router /api/copilot and /api/cdc endpoints cleanly", async () => {
    const getRes = await getCopilotApi();
    expect(getRes.status).toBe(200);
    const meta = (await getRes.json()) as { mode: string; presets: unknown[] };
    expect(meta.presets.length).toBe(4);

    const badPost = await postCopilotApi(
      new Request("http://localhost:3000/api/copilot", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ query: "   " }),
      }),
    );
    expect(badPost.status).toBe(400);

    const goodPost = await postCopilotApi(
      new Request("http://localhost:3000/api/copilot", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          query: "Invoice workers hitting PG_LOCK_TIMEOUT",
          incidentId: "INC-4835",
        }),
      }),
    );
    expect(goodPost.status).toBe(200);
    const payload = (await goodPost.json()) as {
      resolvedIncidentId: string;
      cypher: { rootCauseService: { upstream_service: string } | null };
    };
    expect(payload.resolvedIncidentId).toBe("INC-4835");
    expect(payload.cypher.rootCauseService?.upstream_service).toBe("mvcc-lock-manager");

    const controller = new AbortController();
    const sseRes = await getCdcSseApi(
      new Request("http://localhost:3000/api/cdc", { signal: controller.signal }),
    );
    expect(sseRes.headers.get("content-type")).toContain("text/event-stream");
    controller.abort();
  });
});

describe("Live Mode — Real OriginChainDB HTTP Contract Verification", () => {
  it("sends exact OriginChainDB paths, headers, and JSON payloads across all 5 doors + SSE stream", async () => {
    await withMockOriginChainDBServer(
      (req, res) => {
        if (req.url.endsWith("/sql")) {
          res.writeHead(200, { "Content-Type": "application/json", "x-oc-request-id": "req-sql-1" });
          res.end(
            JSON.stringify({
              kind: "select",
              rows: [
                {
                  incident_id: "INC-4821",
                  error_code: "ERR_RAFT_QUORUM_429",
                  severity: "sev1",
                  incident_status: "investigating",
                  entry_service: "checkout-api",
                  region_group: "eu-central-ha",
                  opened_at: "2026-12-31T14:12:08Z",
                  symptom_summary: "Quorum append backpressure",
                  account_id: "acct-northstar",
                  account_name: "Northstar Global Payments",
                  sla_plan: "mission_critical",
                  response_target_minutes: 15,
                  account_status: "active",
                  annual_contract_usd: 480000,
                  compliance_profile: "PCI-DSS",
                },
              ],
            }),
          );
          return;
        }

        if (req.url.endsWith("/es/runbooks/_search")) {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(
            JSON.stringify({
              took: 2,
              timed_out: false,
              hits: {
                total: { value: 1, relation: "eq" },
                max_score: 16.5,
                hits: [
                  {
                    _index: "runbooks",
                    _id: "rb-raft-quorum-429",
                    _score: 16.5,
                    _source: {
                      id: "rb-raft-quorum-429",
                      title: "Mitigating ERR_RAFT_QUORUM_429",
                      domain: "consensus",
                      severity: "sev1",
                      target_service: "wal-fsync-journal",
                      remediation_steps: ["Enable 2ms WAL group-commit batching"],
                    },
                    highlight: {
                      body: ["<mark>ERR_RAFT_QUORUM_429</mark> on wal-fsync-journal"],
                    },
                  },
                ],
              },
              aggregations: {
                by_severity: { buckets: [{ key: "sev1", doc_count: 1 }] },
              },
            }),
          );
          return;
        }

        if (req.url.endsWith("/vector/runbooks_vec/topk")) {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(
            JSON.stringify([
              {
                id: "rb-raft-quorum-429",
                score: 0.9482,
                metadata: {
                  title: "Mitigating ERR_RAFT_QUORUM_429",
                  domain: "consensus",
                  target_service: "wal-fsync-journal",
                },
              },
            ]),
          );
          return;
        }

        if (req.url.endsWith("/cypher")) {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(
            JSON.stringify({
              kind: "select",
              rows: [
                {
                  incident_id: "INC-4821",
                  entry_service: "checkout-api",
                  hop_depth: 3,
                  upstream_service: "wal-fsync-journal",
                  upstream_layer: "storage",
                  health_state: "critical",
                  owner_team: "storage-consensus",
                  p99_latency_ms: 374,
                  call_mode: "wal_tail",
                  recent_change: "Compaction contention on NVMe volume",
                  causal_path: "checkout-api -> ledger-writer -> consensus-raft-core -> wal-fsync-journal",
                },
              ],
            }),
          );
          return;
        }

        if (req.url.includes("/cdc/changes")) {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(
            JSON.stringify({
              events: [
                {
                  cursor: "000000482910:0000",
                  lsn: 482910,
                  op_index: 0,
                  ts_micros: 1798726328104000,
                  model: "sql",
                  op: "upsert",
                  collection: "active_incidents",
                  record_id: "INC-4821",
                },
              ],
              next_cursor: "000000482910:0000",
              head_lsn: 482910,
              head_cursor: "000000482910:0000",
              has_more: false,
            }),
          );
          return;
        }

        if (req.url.includes("/cdc/stream")) {
          res.writeHead(200, { "Content-Type": "text/event-stream" });
          res.write(
            `event: change\nid: 000000482920:0000\ndata: ${JSON.stringify({
              cursor: "000000482920:0000",
              lsn: 482920,
              op_index: 0,
              ts_micros: 1798726331000000,
              model: "graph",
              op: "upsert",
              collection: "Service",
              record_id: "wal-fsync-journal",
            })}\n\n`,
          );
          res.end();
          return;
        }

        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true, kind: "ddl", rows: [] }));
      },
      async (ocUrl, requests) => {
        const client = new OriginChainDBClient({
          url: ocUrl,
          token: "oc_live_contract_token_xyz",
        });

        expect(client.mode).toBe("live");

        const result = await runHybridGraphRag(client, {
          query: "Checkout failing with ERR_RAFT_QUORUM_429",
          incidentId: "INC-4821",
          topK: 3,
        });

        expect(result.mode).toBe("live");
        expect(result.fusedRanking[0]!.id).toBe("rb-raft-quorum-429");
        expect(result.fusedRanking[0]!.graphBoostApplied).toBe(true);
        expect(result.cypher.rootCauseService?.upstream_service).toBe("wal-fsync-journal");

        // Verify exact OriginChainDB SDK headers and door paths
        for (const req of requests) {
          expect(req.headers.authorization).toBe("Bearer oc_live_contract_token_xyz");
          expect(req.headers["x-oc-logical-request-id"]).toMatch(/^[0-9a-f-]{36}$/);
          expect(req.headers["x-oc-attempt"]).toBe("1");
          if (req.method === "POST" || req.method === "PUT") {
            expect(req.headers["idempotency-key"]).toMatch(/^[0-9a-f-]{36}$/);
          }
        }

        const sqlReq = requests.find((r) => r.url.endsWith("/sql"))!;
        expect(sqlReq.method).toBe("POST");
        expect((sqlReq.body as { params: unknown[] }).params).toEqual([
          "INC-4821",
          "ERR_RAFT_QUORUM_429",
        ]);

        const vecReq = requests.find((r) => r.url.endsWith("/vector/runbooks_vec/topk"))!;
        expect(vecReq.method).toBe("POST");
        expect((vecReq.body as { dim: number; metric: string; mode: string }).dim).toBe(
          EMBEDDING_DIM,
        );
        expect((vecReq.body as { metric: string }).metric).toBe("cosine");
        expect((vecReq.body as { mode: string }).mode).toBe("high_recall");

        const cypherReq = requests.find((r) => r.url.endsWith("/cypher"))!;
        expect(cypherReq.method).toBe("POST");
        expect((cypherReq.body as { params: Record<string, unknown> }).params).toEqual({
          incidentId: "INC-4821",
        });

        // Verify SSE CDC streaming + Last-Event-ID resume header
        const streamed: string[] = [];
        for await (const ev of client.cdcStream({
          slot: "copilot_graphrag_slot",
          lastEventId: "000000482910:0000",
        })) {
          streamed.push(ev.cursor);
        }
        expect(streamed).toEqual(["000000482920:0000"]);
        const streamReq = requests.find((r) => r.url.includes("/cdc/stream"))!;
        expect(streamReq.headers["last-event-id"]).toBe("000000482910:0000");

        // Verify idempotent seed against Live Mode mock server
        const seedSummary = await seedOriginChainDB(client);
        expect(seedSummary.mode).toBe("live");
        expect(seedSummary.esDocumentsSeeded).toBe(8);
        expect(seedSummary.vectorPointsSeeded).toBe(8);
      },
    );
  });
});

describe("Public Repository Boundary & Cloud-Neutral Naming Guard", () => {
  it("contains zero forbidden vendor terms, private forge URLs, or standalone product naming", () => {
    const repoRoot = path.resolve(__dirname, "..");
    const skipDirs = new Set(["node_modules", ".next", ".git", "dist", "coverage"]);
    const filesToScan: string[] = [];

    function walk(dir: string) {
      for (const entry of readdirSync(dir)) {
        if (skipDirs.has(entry)) continue;
        const full = path.join(dir, entry);
        const st = statSync(full);
        if (st.isDirectory()) {
          walk(full);
        } else if (
          /\.(ts|tsx|js|mjs|json|md|yml|yaml|css|example)$/i.test(entry) &&
          entry !== "package-lock.json" &&
          entry !== "hybrid-graphrag.test.ts"
        ) {
          filesToScan.push(full);
        }
      }
    }

    walk(repoRoot);
    expect(filesToScan.length).toBeGreaterThan(10);

    // Construct forbidden patterns dynamically so this test file itself stays clean
    const forbiddenVendorWords = [
      "A" + "WS",
      "E" + "C2",
      "S" + "3",
      "Bed" + "rock",
      "Cloud" + "Front",
      "ap-south" + "-1",
      "A" + "RN",
    ];
    const forbiddenTerms = ["ti" + "er", "ti" + "ers", "pool" + "ed", "git" + "ea"];

    for (const filePath of filesToScan) {
      const content = readFileSync(filePath, "utf8");
      const rel = path.relative(repoRoot, filePath);

      for (const vendor of forbiddenVendorWords) {
        const re = new RegExp(`\\b${vendor}\\b`, "i");
        expect(re.test(content), `Forbidden vendor term "${vendor}" in ${rel}`).toBe(false);
      }

      for (const term of forbiddenTerms) {
        const re = new RegExp(`\\b${term}\\b`, "i");
        expect(re.test(content), `Forbidden term "${term}" in ${rel}`).toBe(false);
      }

      // Standalone "OriginChain" not followed by "DB" (case-sensitive product brand check)
      const standaloneBrand = /\bOriginChain(?!DB)\b/;
      expect(
        standaloneBrand.test(content),
        `Standalone brand without DB suffix found in ${rel}`,
      ).toBe(false);
    }
  });
});
