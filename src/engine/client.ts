/**
 * Unified OriginChainDB TypeScript client supporting:
 *   1. Live Mode — when `OC_URL` + `OC_TOKEN` are configured, executes real
 *      HTTPS requests against OriginChainDB's unified doors:
 *        - SQL relational engine:      POST $OC_URL/sql
 *        - Elasticsearch BM25 facade:  POST $OC_URL/es/runbooks/_search
 *        - HNSW vector engine:         POST $OC_URL/vector/runbooks_vec/topk
 *        - Cypher graph engine:        POST $OC_URL/cypher
 *        - Multi-model WAL CDC:        POST $OC_URL/cdc/slots
 *                                      GET  $OC_URL/cdc/changes
 *                                      GET  $OC_URL/cdc/stream
 *   2. Instant Demo Mode — deterministic built-in multi-modal execution over
 *      the exact same request/response contracts so `npm run demo` and
 *      `npm run dev` work in 5 seconds before provisioning credentials.
 */

import {
  ACTIVE_INCIDENTS,
  computeDeterministicEmbedding,
  cosineSimilarity,
  DEMO_CDC_EVENTS,
  EMBEDDING_DIM,
  INCIDENT_AFFECTS,
  RUNBOOKS,
  SERVICE_DEPENDENCIES,
  SERVICE_NODES,
  SUPPORT_ACCOUNTS,
  type RunbookDocument,
} from "./dataset";

export type EngineMode = "live" | "demo";

export type FetchLike = (
  input: string | URL | Request,
  init?: RequestInit,
) => Promise<Response>;

export interface OriginChainDBClientOptions {
  /** Database HTTPS address from Connect (`OC_URL`). Used verbatim; door paths are appended. */
  url?: string;
  /** Database access token (`OC_TOKEN`), sent as `Authorization: Bearer <token>`. */
  token?: string;
  /** Explicit execution mode; auto-detected from `url` + `token` when omitted. */
  mode?: EngineMode;
  /** Per-request timeout in milliseconds (default: 60000, matching official SDK). */
  timeoutMs?: number;
  /** Injected fetch implementation for unit/contract testing. */
  fetch?: FetchLike;
}

export interface RequestTrace {
  modality: "sql" | "elasticsearch" | "vector" | "cypher" | "cdc";
  method: "GET" | "POST" | "PUT" | "DELETE";
  /** Door path appended to `OC_URL` (e.g. `/sql`, `/es/runbooks/_search`, `/vector/runbooks_vec/topk`, `/cypher`, `/cdc/changes`). */
  path: string;
  requestBody?: unknown;
  status: number;
  latencyMs: number;
  mode: EngineMode;
}

export interface SqlSelectResponse<TRow = Record<string, unknown>> {
  kind: "select" | "insert" | "update" | "delete" | "ddl";
  rows: TRow[];
  columns?: string[];
  rows_affected?: number;
}

export interface EsSearchRequest {
  size?: number;
  query: Record<string, unknown>;
  highlight?: {
    pre_tags?: string[];
    post_tags?: string[];
    fields: Record<string, Record<string, unknown>>;
  };
  aggs?: Record<string, unknown>;
}

export interface EsHit<TSource = Record<string, unknown>> {
  _index: string;
  _id: string;
  _score: number;
  _source: TSource;
  highlight?: Record<string, string[]>;
}

export interface EsSearchResponse<TSource = Record<string, unknown>> {
  took: number;
  timed_out: boolean;
  hits: {
    total: { value: number; relation: "eq" };
    max_score: number | null;
    hits: Array<EsHit<TSource>>;
  };
  aggregations?: {
    by_severity?: {
      buckets: Array<{ key: string; doc_count: number }>;
    };
  };
}

export interface VectorPutRequest {
  id: string;
  embedding: number[];
  dim: number;
  metric?: "cosine" | "dot" | "l2";
  metadata?: Record<string, unknown>;
}

export interface VectorTopkRequest {
  query: number[];
  k: number;
  dim: number;
  metric?: "cosine" | "dot" | "l2";
  filter?: Record<string, unknown>;
  mode?: "fast" | "high_recall";
}

export interface VectorHit {
  id: string;
  score: number;
  metadata?: Record<string, unknown>;
}

export interface CypherResponse<TRow = Record<string, unknown>> {
  kind: "select";
  rows: TRow[];
}

export type CdcModel = "sql" | "vector" | "graph" | "fulltext" | "ddl";

export interface CdcEvent {
  cursor: string;
  lsn: number;
  op_index: number;
  ts_micros: number;
  tx_id?: string;
  model: CdcModel;
  op: string;
  collection: string;
  record_id: unknown;
  payload?: Record<string, unknown> | null;
}

export interface CdcSlotStatus {
  name: string;
  confirmed_cursor: string;
  confirmed_lsn: number;
  restart_lsn: number;
  snapshot_pending: boolean;
  head_lsn: number;
  lag_segments: number;
  lag_bytes_approx: number;
}

export interface CdcPollBatch {
  events: CdcEvent[];
  next_cursor: string;
  head_lsn: number;
  head_cursor: string;
  has_more: boolean;
}

export class OriginChainDBApiError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
    public readonly requestId?: string,
  ) {
    super(message);
    this.name = "OriginChainDBApiError";
  }
}

const MUTATING_METHODS = new Set(["POST", "PUT", "PATCH", "DELETE"]);

function isLoopbackHost(hostname: string): boolean {
  const h = hostname.toLowerCase();
  return h === "localhost" || h === "[::1]" || /^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(h);
}

/**
 * Validates `OC_URL` using the exact rules of the official `originchaindb` TypeScript SDK:
 * - Opaque HTTPS address from Connect (trailing slashes trimmed, never split or rewritten)
 * - Plain HTTP allowed only for local loopback (`localhost`, `127.0.0.1`, `[::1]`)
 * - Rejects embedded credentials, query strings, fragments, or control/whitespace chars
 */
export function validateOriginChainDBUrl(raw: string): string {
  if (!raw || typeof raw !== "string") {
    throw new Error(
      "OC_URL is required for Live Mode. Connect over HTTPS with OC_URL and OC_TOKEN.",
    );
  }
  if (/[\s\u0000-\u001f\u007f-\u009f\u200b-\u200d\u2060\ufeff]/u.test(raw)) {
    throw new Error("OC_URL contains whitespace or control characters.");
  }
  if (/[?#]/.test(raw)) {
    throw new Error("OC_URL must not contain a query (?) or fragment (#). Use it verbatim from Connect.");
  }
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    throw new Error("OC_URL must be a valid absolute https:// address.");
  }
  if (parsed.username || parsed.password) {
    throw new Error("OC_URL must not contain a username or password; pass credentials via OC_TOKEN.");
  }
  const isHttps = parsed.protocol === "https:";
  const isLocalHttp = parsed.protocol === "http:" && isLoopbackHost(parsed.hostname);
  if (!isHttps && !isLocalHttp) {
    throw new Error(
      "OC_URL must start with https:// (plain http:// is permitted only on localhost / 127.0.0.1 / [::1]).",
    );
  }
  return raw.replace(/\/+$/, "");
}

export function validateOriginChainDBToken(raw: string): string {
  if (!raw || typeof raw !== "string") {
    throw new Error("OC_TOKEN is required for Live Mode.");
  }
  if (!/^[\x21-\x7e]+$/.test(raw)) {
    throw new Error("OC_TOKEN must be a single line of printable ASCII without spaces.");
  }
  return raw;
}

function newUuid(): string {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return globalThis.crypto.randomUUID();
  }
  let out = "";
  for (let i = 0; i < 16; i++) {
    let r = (Math.random() * 256) | 0;
    if (i === 6) r = (r & 0x0f) | 0x40;
    if (i === 8) r = (r & 0x3f) | 0x80;
    out += r.toString(16).padStart(2, "0");
    if (i === 3 || i === 5 || i === 7 || i === 9) out += "-";
  }
  return out;
}

function escapeRegExp(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

export class OriginChainDBClient {
  public readonly mode: EngineMode;
  public readonly url: string | undefined;
  private readonly token: string | undefined;
  private readonly timeoutMs: number;
  private readonly fetchImpl: FetchLike;

  /** Create a client from `process.env.OC_URL` and `process.env.OC_TOKEN`, falling back to Instant Demo Mode when unset. */
  static fromEnv(
    overrides: Omit<OriginChainDBClientOptions, "url" | "token"> & {
      env?: Record<string, string | undefined>;
    } = {},
  ): OriginChainDBClient {
    const env = overrides.env ?? (typeof process !== "undefined" ? process.env : {});
    const rawUrl = env.OC_URL?.trim();
    const rawToken = env.OC_TOKEN?.trim();
    if (rawUrl && rawToken) {
      return new OriginChainDBClient({
        ...overrides,
        url: rawUrl,
        token: rawToken,
        mode: overrides.mode ?? "live",
      });
    }
    return new OriginChainDBClient({
      ...overrides,
      mode: "demo",
    });
  }

  constructor(options: OriginChainDBClientOptions = {}) {
    const hasCredentials = Boolean(options.url && options.token);
    this.mode = options.mode ?? (hasCredentials ? "live" : "demo");
    if (this.mode === "live") {
      this.url = validateOriginChainDBUrl(options.url ?? "");
      this.token = validateOriginChainDBToken(options.token ?? "");
    } else {
      this.url = undefined;
      this.token = undefined;
    }
    this.timeoutMs = options.timeoutMs ?? 60_000;
    this.fetchImpl =
      options.fetch ??
      ((input, init) => {
        if (typeof globalThis.fetch !== "function") {
          throw new Error("Global fetch is unavailable; run on Node.js 20+ or pass `fetch` in options.");
        }
        return globalThis.fetch(input, init);
      });
  }

  private buildHeaders(
    method: string,
    extra: Record<string, string> = {},
    hasBody = false,
  ): Record<string, string> {
    const headers: Record<string, string> = {
      accept: "application/json",
      authorization: `Bearer ${this.token}`,
      "x-oc-logical-request-id": newUuid(),
      "x-oc-attempt": "1",
      ...extra,
    };
    if (hasBody && !headers["content-type"]) {
      headers["content-type"] = "application/json";
    }
    if (MUTATING_METHODS.has(method.toUpperCase()) && !headers["idempotency-key"]) {
      headers["idempotency-key"] = newUuid();
    }
    return headers;
  }

  private async requestLive<T>(
    modality: RequestTrace["modality"],
    method: RequestTrace["method"],
    doorPath: string,
    body?: unknown,
  ): Promise<{ data: T; trace: RequestTrace }> {
    const started = performance.now();
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), this.timeoutMs);
    try {
      const serialized = body !== undefined ? JSON.stringify(body) : undefined;
      const res = await this.fetchImpl(`${this.url}${doorPath}`, {
        method,
        headers: this.buildHeaders(method, {}, serialized !== undefined),
        body: serialized,
        redirect: "manual",
        signal: controller.signal,
      });
      const latencyMs = Number((performance.now() - started).toFixed(2));
      const text = res.status === 204 ? "" : await res.text();
      let parsed: unknown = undefined;
      if (text) {
        try {
          parsed = JSON.parse(text);
        } catch {
          parsed = text;
        }
      }
      if (!res.ok) {
        const reqId = res.headers.get("x-oc-request-id") ?? undefined;
        let code = "http_error";
        let msg = `HTTP ${res.status} on ${method} ${doorPath}`;
        if (parsed && typeof parsed === "object" && "error" in parsed) {
          const errVal = (parsed as { error?: unknown }).error;
          if (typeof errVal === "string") {
            code = errVal;
            msg = errVal;
          } else if (errVal && typeof errVal === "object") {
            code = String((errVal as { code?: unknown }).code ?? code);
            msg = String((errVal as { message?: unknown }).message ?? msg);
          }
        }
        throw new OriginChainDBApiError(res.status, code, msg, reqId);
      }
      return {
        data: parsed as T,
        trace: {
          modality,
          method,
          path: doorPath,
          requestBody: body,
          status: res.status,
          latencyMs,
          mode: "live",
        },
      };
    } finally {
      clearTimeout(timer);
    }
  }

  // ── 1. SQL Relational Door (`POST $OC_URL/sql`) ──────────────────────────

  async sqlQuery<TRow = Record<string, unknown>>(
    sql: string,
    params: unknown[] = [],
  ): Promise<{ data: SqlSelectResponse<TRow>; trace: RequestTrace }> {
    const payload = params.length > 0 ? { sql, params } : { sql };
    if (this.mode === "live") {
      return this.requestLive<SqlSelectResponse<TRow>>("sql", "POST", "/sql", payload);
    }

    const started = performance.now();
    const rows = this.evaluateDemoSql(sql, params) as TRow[];
    const latencyMs = Number(Math.max(0.42, performance.now() - started).toFixed(2));
    return {
      data: {
        kind: "select",
        rows,
        columns: rows.length > 0 ? Object.keys(rows[0] as Record<string, unknown>) : [],
      },
      trace: {
        modality: "sql",
        method: "POST",
        path: "/sql",
        requestBody: payload,
        status: 200,
        latencyMs,
        mode: "demo",
      },
    };
  }

  async sqlExec(
    sql: string,
    params: unknown[] = [],
  ): Promise<{ data: SqlSelectResponse; trace: RequestTrace }> {
    const payload = params.length > 0 ? { sql, params } : { sql };
    if (this.mode === "live") {
      return this.requestLive<SqlSelectResponse>("sql", "POST", "/sql", payload);
    }
    return {
      data: { kind: "ddl", rows: [], rows_affected: 1 },
      trace: {
        modality: "sql",
        method: "POST",
        path: "/sql",
        requestBody: payload,
        status: 200,
        latencyMs: 0.35,
        mode: "demo",
      },
    };
  }

  // ── 2. Elasticsearch-Compatible BM25 DSL Door (`$OC_URL/es/runbooks/...`) ─

  async esPutIndex(
    index: string,
    body: Record<string, unknown>,
  ): Promise<{ data: Record<string, unknown>; trace: RequestTrace }> {
    const path = `/es/${encodeURIComponent(index)}`;
    if (this.mode === "live") {
      return this.requestLive<Record<string, unknown>>("elasticsearch", "PUT", path, body);
    }
    return {
      data: { acknowledged: true, shards_acknowledged: true, index },
      trace: {
        modality: "elasticsearch",
        method: "PUT",
        path,
        requestBody: body,
        status: 200,
        latencyMs: 0.48,
        mode: "demo",
      },
    };
  }

  async esPutDoc(
    index: string,
    id: string,
    doc: Record<string, unknown>,
  ): Promise<{ data: Record<string, unknown>; trace: RequestTrace }> {
    const path = `/es/${encodeURIComponent(index)}/_doc/${encodeURIComponent(id)}?refresh=true`;
    if (this.mode === "live") {
      return this.requestLive<Record<string, unknown>>("elasticsearch", "PUT", path, doc);
    }
    return {
      data: { _index: index, _id: id, result: "created" },
      trace: {
        modality: "elasticsearch",
        method: "PUT",
        path,
        requestBody: doc,
        status: 201,
        latencyMs: 0.39,
        mode: "demo",
      },
    };
  }

  async esSearch<TSource = RunbookDocument>(
    index: string,
    body: EsSearchRequest,
  ): Promise<{ data: EsSearchResponse<TSource>; trace: RequestTrace }> {
    const path = `/es/${encodeURIComponent(index)}/_search`;
    if (this.mode === "live") {
      return this.requestLive<EsSearchResponse<TSource>>("elasticsearch", "POST", path, body);
    }

    const started = performance.now();
    const response = this.evaluateDemoEsSearch(index, body) as unknown as EsSearchResponse<TSource>;
    const latencyMs = Number(Math.max(0.68, performance.now() - started).toFixed(2));
    return {
      data: response,
      trace: {
        modality: "elasticsearch",
        method: "POST",
        path,
        requestBody: body,
        status: 200,
        latencyMs,
        mode: "demo",
      },
    };
  }

  // ── 3. HNSW Vector Search Door (`POST $OC_URL/vector/:table/topk`) ───────

  async vectorPut(
    table: string,
    point: VectorPutRequest,
  ): Promise<{ data: Record<string, unknown> | undefined; trace: RequestTrace }> {
    const path = `/vector/${encodeURIComponent(table)}/put`;
    if (this.mode === "live") {
      return this.requestLive<Record<string, unknown> | undefined>("vector", "POST", path, point);
    }
    return {
      data: { ok: true },
      trace: {
        modality: "vector",
        method: "POST",
        path,
        requestBody: point,
        status: 200,
        latencyMs: 0.31,
        mode: "demo",
      },
    };
  }

  async vectorSearch(
    table: string,
    req: VectorTopkRequest,
  ): Promise<{ data: VectorHit[]; trace: RequestTrace }> {
    const path = `/vector/${encodeURIComponent(table)}/topk`;
    const body: VectorTopkRequest = {
      query: req.query,
      k: req.k,
      dim: req.dim,
      metric: req.metric ?? "cosine",
      ...(req.filter && Object.keys(req.filter).length > 0 ? { filter: req.filter } : {}),
      mode: req.mode ?? "high_recall",
    };

    if (this.mode === "live") {
      const live = await this.requestLive<VectorHit[] | { hits: VectorHit[] }>(
        "vector",
        "POST",
        path,
        body,
      );
      const hits = Array.isArray(live.data) ? live.data : live.data.hits;
      return { data: hits, trace: live.trace };
    }

    const started = performance.now();
    const hits = this.evaluateDemoVectorSearch(body);
    const latencyMs = Number(Math.max(0.54, performance.now() - started).toFixed(2));
    return {
      data: hits,
      trace: {
        modality: "vector",
        method: "POST",
        path,
        requestBody: body,
        status: 200,
        latencyMs,
        mode: "demo",
      },
    };
  }

  // ── 4. Cypher Graph Traversal Door (`POST $OC_URL/cypher`) ───────────────

  async cypherQuery<TRow = Record<string, unknown>>(
    cypher: string,
    params: Record<string, unknown> = {},
  ): Promise<{ data: CypherResponse<TRow>; trace: RequestTrace }> {
    const body = { cypher, params };
    if (this.mode === "live") {
      return this.requestLive<CypherResponse<TRow>>("cypher", "POST", "/cypher", body);
    }

    const started = performance.now();
    const rows = this.evaluateDemoCypher(cypher, params) as TRow[];
    const latencyMs = Number(Math.max(0.61, performance.now() - started).toFixed(2));
    return {
      data: { kind: "select", rows },
      trace: {
        modality: "cypher",
        method: "POST",
        path: "/cypher",
        requestBody: body,
        status: 200,
        latencyMs,
        mode: "demo",
      },
    };
  }

  // ── 5. Multi-Model CDC & Real-Time Streaming (`$OC_URL/cdc/...`) ─────────

  async cdcCreateSlot(opts: {
    name: string;
    from?: "earliest" | "latest";
    snapshot?: boolean;
    models?: CdcModel[];
    ifNotExists?: boolean;
  }): Promise<{ data: CdcSlotStatus; trace: RequestTrace }> {
    const body = {
      name: opts.name,
      from: opts.from ?? "earliest",
      snapshot: opts.snapshot ?? false,
      models: opts.models ?? ["sql", "vector", "graph", "fulltext"],
      if_not_exists: opts.ifNotExists ?? true,
    };
    if (this.mode === "live") {
      return this.requestLive<CdcSlotStatus>("cdc", "POST", "/cdc/slots", body);
    }
    return {
      data: {
        name: opts.name,
        confirmed_cursor: "000000482910:0000",
        confirmed_lsn: 482910,
        restart_lsn: 482910,
        snapshot_pending: false,
        head_lsn: 482915,
        lag_segments: 0,
        lag_bytes_approx: 0,
      },
      trace: {
        modality: "cdc",
        method: "POST",
        path: "/cdc/slots",
        requestBody: body,
        status: 200,
        latencyMs: 0.34,
        mode: "demo",
      },
    };
  }

  async cdcChanges(opts: {
    slot?: string;
    models?: CdcModel[];
    limit?: number;
    since?: string;
  } = {}): Promise<{ data: CdcPollBatch; trace: RequestTrace }> {
    const qs = new URLSearchParams();
    if (opts.slot) qs.set("slot", opts.slot);
    if (opts.since) qs.set("since", opts.since);
    if (opts.models?.length) qs.set("models", opts.models.join(","));
    if (opts.limit) qs.set("limit", String(opts.limit));
    const path = qs.size > 0 ? `/cdc/changes?${qs.toString()}` : "/cdc/changes";

    if (this.mode === "live") {
      return this.requestLive<CdcPollBatch>("cdc", "GET", path);
    }

    const started = performance.now();
    const allowedModels = opts.models ? new Set(opts.models) : undefined;
    const filtered = DEMO_CDC_EVENTS.filter((e) => !allowedModels || allowedModels.has(e.model));
    const limited = filtered.slice(0, opts.limit ?? 10).map((e) => ({
      cursor: e.cursor,
      lsn: e.lsn,
      op_index: e.op_index,
      ts_micros: e.ts_micros,
      tx_id: e.tx_id,
      model: e.model,
      op: e.op,
      collection: e.collection,
      record_id: e.record_id,
      payload: e.payload,
    }));
    const lastCursor = limited.at(-1)?.cursor ?? "000000482915:0000";
    const latencyMs = Number(Math.max(0.29, performance.now() - started).toFixed(2));
    return {
      data: {
        events: limited,
        next_cursor: lastCursor,
        head_lsn: 482915,
        head_cursor: "000000482915:0000",
        has_more: false,
      },
      trace: {
        modality: "cdc",
        method: "GET",
        path,
        status: 200,
        latencyMs,
        mode: "demo",
      },
    };
  }

  /**
   * Streams real-time multi-model WAL CDC events over Server-Sent Events (`GET $OC_URL/cdc/stream`).
   * Parses `event: change | snapshot` frames and supports `Last-Event-ID` cursor resume.
   */
  async *cdcStream(opts: {
    slot?: string;
    models?: CdcModel[];
    heartbeatMs?: number;
    lastEventId?: string;
    signal?: AbortSignal;
  } = {}): AsyncGenerator<CdcEvent, void, void> {
    if (this.mode === "demo") {
      for (const ev of DEMO_CDC_EVENTS) {
        if (opts.signal?.aborted) return;
        yield {
          cursor: ev.cursor,
          lsn: ev.lsn,
          op_index: ev.op_index,
          ts_micros: ev.ts_micros,
          tx_id: ev.tx_id,
          model: ev.model,
          op: ev.op,
          collection: ev.collection,
          record_id: ev.record_id,
          payload: ev.payload,
        };
      }
      return;
    }

    const qs = new URLSearchParams();
    if (opts.slot) qs.set("slot", opts.slot);
    if (opts.models?.length) qs.set("models", opts.models.join(","));
    if (opts.heartbeatMs) qs.set("heartbeat_ms", String(opts.heartbeatMs));
    const path = qs.size > 0 ? `/cdc/stream?${qs.toString()}` : "/cdc/stream";

    const extraHeaders: Record<string, string> = {
      accept: "text/event-stream",
    };
    if (opts.lastEventId) {
      extraHeaders["last-event-id"] = opts.lastEventId;
    }

    const res = await this.fetchImpl(`${this.url}${path}`, {
      method: "GET",
      headers: this.buildHeaders("GET", extraHeaders, false),
      signal: opts.signal,
    });
    if (!res.ok || !res.body) {
      throw new OriginChainDBApiError(
        res.status,
        "cdc_stream_failed",
        `Failed to open CDC SSE stream (${res.status})`,
      );
    }

    const reader = res.body.getReader();
    const decoder = new TextDecoder("utf-8");
    let buffer = "";
    let eventName = "message";
    let eventId = "";
    let dataLines: string[] = [];

    try {
      while (true) {
        opts.signal?.throwIfAborted();
        const { done, value } = await reader.read();
        buffer += done ? decoder.decode() : decoder.decode(value, { stream: true });

        const lines = buffer.split(/\r?\n/);
        buffer = done ? "" : (lines.pop() ?? "");

        for (const line of lines) {
          if (line === "") {
            if (
              dataLines.length > 0 &&
              (eventName === "change" || eventName === "snapshot" || eventName === "message")
            ) {
              const parsed = JSON.parse(dataLines.join("\n")) as CdcEvent;
              if (eventId && !parsed.cursor) parsed.cursor = eventId;
              yield parsed;
            }
            eventName = "message";
            eventId = "";
            dataLines = [];
          } else if (!line.startsWith(":")) {
            const idx = line.indexOf(":");
            const field = idx === -1 ? line : line.slice(0, idx);
            let val = idx === -1 ? "" : line.slice(idx + 1);
            if (val.startsWith(" ")) val = val.slice(1);
            if (field === "event") eventName = val;
            else if (field === "id") eventId = val;
            else if (field === "data") dataLines.push(val);
          }
        }
        if (done) break;
      }
    } finally {
      try {
        await reader.cancel();
      } catch {
        // Ignore stream cancellation noise during cleanup
      }
    }
  }

  // ── Instant Demo Mode Evaluators (100% deterministic, zero network) ─────

  private evaluateDemoSql(sql: string, params: unknown[]): Array<Record<string, unknown>> {
    const paramIncidentOrError = typeof params[0] === "string" ? params[0].trim() : "";
    const paramFallbackCode = typeof params[1] === "string" ? params[1].trim() : "";

    const joined = ACTIVE_INCIDENTS.map((inc) => {
      const acct = SUPPORT_ACCOUNTS.find((a) => a.account_id === inc.account_id)!;
      return {
        incident_id: inc.incident_id,
        error_code: inc.error_code,
        severity: inc.severity,
        incident_status: inc.status,
        entry_service: inc.entry_service,
        region_group: inc.region_group,
        opened_at: inc.opened_at,
        symptom_summary: inc.symptom_summary,
        account_id: acct.account_id,
        account_name: acct.account_name,
        sla_plan: acct.sla_plan,
        response_target_minutes: acct.response_target_minutes,
        account_status: acct.account_status,
        annual_contract_usd: acct.annual_contract_usd,
        compliance_profile: acct.compliance_profile,
      };
    });

    if (!sql.toLowerCase().includes("active_incidents")) {
      return joined;
    }

    const exact = joined.filter(
      (row) =>
        (paramIncidentOrError &&
          (row.incident_id.toLowerCase() === paramIncidentOrError.toLowerCase() ||
            row.error_code.toLowerCase() === paramIncidentOrError.toLowerCase())) ||
        (paramFallbackCode && row.error_code.toLowerCase() === paramFallbackCode.toLowerCase()),
    );
    if (exact.length > 0) return exact;

    // Semantic fallback when custom natural-language query has no explicit incident ID / error code
    if (paramIncidentOrError) {
      const qEmb = computeDeterministicEmbedding(paramIncidentOrError);
      const ranked = [...joined]
        .map((row) => ({
          row,
          sim: cosineSimilarity(
            qEmb,
            computeDeterministicEmbedding(`${row.error_code} ${row.entry_service} ${row.symptom_summary}`),
          ),
        }))
        .sort((a, b) => b.sim - a.sim);
      return ranked.slice(0, 1).map((r) => r.row);
    }

    return joined.slice(0, 1);
  }

  private evaluateDemoEsSearch(
    index: string,
    body: EsSearchRequest,
  ): EsSearchResponse<RunbookDocument> {
    const rawJson = JSON.stringify(body.query).toLowerCase();
    const queryText = extractQueryText(body.query);
    const tokens = queryText
      .toLowerCase()
      .split(/[^a-z0-9_]+/)
      .filter((t) => t.length >= 2);

    const domainFilter = extractDomainFilter(body.query);

    const matchedDocs = RUNBOOKS.filter((doc) => !domainFilter || doc.domain === domainFilter).map(
      (doc) => {
        let score = 0;
        const searchableTitle = doc.title.toLowerCase();
        const searchableBody = `${doc.summary} ${doc.body}`.toLowerCase();

        // Exact error code boost (simulating ES term/phrase boost)
        for (const code of doc.error_codes) {
          const lowerCode = code.toLowerCase();
          if (rawJson.includes(lowerCode)) {
            score += 9.4;
          }
        }

        // BM25-style TF saturation + field length weighting
        for (const tok of tokens) {
          if (searchableTitle.includes(tok)) {
            score += 2.35;
          }
          if (searchableBody.includes(tok)) {
            score += 1.25;
          }
          if (doc.target_service.toLowerCase().includes(tok)) {
            score += 1.8;
          }
        }

        // Phrase proximity bonus
        for (let i = 0; i + 1 < tokens.length; i++) {
          const bigram = `${tokens[i]} ${tokens[i + 1]}`;
          if (searchableTitle.includes(bigram)) score += 2.1;
          if (searchableBody.includes(bigram)) score += 1.4;
        }

        const highlightedSnippet = buildHighlightSnippet(doc, tokens);

        return {
          doc,
          score: Number(score.toFixed(4)),
          highlight: highlightedSnippet ? { body: [highlightedSnippet] } : undefined,
        };
      },
    );

    const positiveHits = matchedDocs
      .filter((m) => m.score > 0)
      .sort((a, b) => b.score - a.score || a.doc.id.localeCompare(b.doc.id));

    const severityCounts = new Map<string, number>();
    for (const item of positiveHits) {
      severityCounts.set(item.doc.severity, (severityCounts.get(item.doc.severity) ?? 0) + 1);
    }

    const size = body.size ?? 5;
    const topHits = positiveHits.slice(0, size);

    return {
      took: 1,
      timed_out: false,
      hits: {
        total: { value: positiveHits.length, relation: "eq" },
        max_score: topHits[0]?.score ?? null,
        hits: topHits.map((item) => ({
          _index: index,
          _id: item.doc.id,
          _score: item.score,
          _source: item.doc,
          ...(item.highlight ? { highlight: item.highlight } : {}),
        })),
      },
      aggregations: {
        by_severity: {
          buckets: Array.from(severityCounts.entries())
            .sort((a, b) => a[0].localeCompare(b[0]))
            .map(([key, doc_count]) => ({ key, doc_count })),
        },
      },
    };
  }

  private evaluateDemoVectorSearch(req: VectorTopkRequest): VectorHit[] {
    const candidates = RUNBOOKS.filter((doc) => {
      if (!req.filter) return true;
      for (const [k, v] of Object.entries(req.filter)) {
        const docVal = (doc as unknown as Record<string, unknown>)[k];
        if (docVal !== undefined && docVal !== v) return false;
      }
      return true;
    });

    const scored = candidates
      .map((doc) => {
        const docVec = computeDeterministicEmbedding(
          `${doc.title} ${doc.error_codes.join(" ")} ${doc.target_service} ${doc.summary} ${doc.body}`,
        );
        const sim = cosineSimilarity(
          req.query.length === EMBEDDING_DIM ? req.query : docVec,
          docVec,
        );
        return {
          id: doc.id,
          score: Number(sim.toFixed(6)),
          metadata: {
            title: doc.title,
            domain: doc.domain,
            severity: doc.severity,
            status: doc.status,
            target_service: doc.target_service,
          },
        };
      })
      .sort((a, b) => b.score - a.score || a.id.localeCompare(b.id));

    return scored.slice(0, req.k);
  }

  private evaluateDemoCypher(
    _cypher: string,
    params: Record<string, unknown>,
  ): Array<Record<string, unknown>> {
    const incidentId = typeof params.incidentId === "string" ? params.incidentId : "INC-4821";
    const affects = INCIDENT_AFFECTS.find((e) => e.incident_id === incidentId) ?? INCIDENT_AFFECTS[0]!;
    const entryNode = SERVICE_NODES.find((n) => n.id === affects.service_id)!;

    // Traverse 1..3 hops along :DEPENDS_ON
    const results: Array<Record<string, unknown>> = [];
    let currentId = entryNode.id;
    const chainIds: string[] = [entryNode.id];

    for (let hop = 1; hop <= 3; hop++) {
      const edge = SERVICE_DEPENDENCIES.find((e) => e.from_service === currentId);
      if (!edge) break;
      const upstream = SERVICE_NODES.find((n) => n.id === edge.to_service);
      if (!upstream) break;
      chainIds.push(upstream.id);

      results.push({
        incident_id: affects.incident_id,
        entry_service: entryNode.name,
        hop_depth: hop,
        upstream_service: upstream.name,
        upstream_layer: upstream.layer,
        health_state: upstream.health_state,
        owner_team: upstream.owner_team,
        p99_latency_ms: upstream.p99_latency_ms,
        call_mode: edge.call_mode,
        recent_change: upstream.recent_change,
        causal_path: chainIds.join(" -> "),
      });

      currentId = upstream.id;
    }

    return results;
  }
}

function extractQueryText(node: unknown): string {
  if (typeof node === "string") return node;
  if (!node || typeof node !== "object") return "";
  if (Array.isArray(node)) return node.map(extractQueryText).join(" ");
  const out: string[] = [];
  for (const [key, val] of Object.entries(node as Record<string, unknown>)) {
    if (key === "query" && typeof val === "string") {
      out.push(val);
    } else if (typeof val === "object" && val !== null) {
      out.push(extractQueryText(val));
    }
  }
  return out.join(" ");
}

function extractDomainFilter(node: unknown): string | undefined {
  if (!node || typeof node !== "object") return undefined;
  const raw = JSON.stringify(node);
  const match = raw.match(/"domain"\s*:\s*"([a-z_]+)"/i);
  return match?.[1];
}

function buildHighlightSnippet(doc: RunbookDocument, tokens: string[]): string {
  const uniqueTokens = Array.from(
    new Set([
      ...doc.error_codes.map((c) => c.toLowerCase()),
      ...tokens.filter((t) => t.length >= 4),
    ]),
  );
  let text = doc.body;
  for (const tok of uniqueTokens) {
    const re = new RegExp(`(${escapeRegExp(tok)})`, "ig");
    text = text.replace(re, "<mark>$1</mark>");
  }
  return text;
}
