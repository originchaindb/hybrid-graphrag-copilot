import { NextResponse } from "next/server";
import { OriginChainDBClient } from "@/engine/client";
import { COPILOT_PRESETS, type RunbookDocument } from "@/engine/dataset";
import { runHybridGraphRag } from "@/engine/hybrid-graphrag";

export const dynamic = "force-dynamic";

const VALID_DOMAINS = new Set(["consensus", "transactions", "vector", "streaming"]);

export async function GET() {
  const client = OriginChainDBClient.fromEnv();
  return NextResponse.json({
    mode: client.mode,
    presets: COPILOT_PRESETS,
  });
}

export async function POST(request: Request) {
  try {
    const body = (await request.json()) as {
      query?: unknown;
      incidentId?: unknown;
      domainFilter?: unknown;
      topK?: unknown;
    };

    const query = typeof body.query === "string" ? body.query.trim() : "";
    if (!query) {
      return NextResponse.json(
        { error: "Request body must include a non-empty `query` string." },
        { status: 400 },
      );
    }

    const incidentId =
      typeof body.incidentId === "string" && body.incidentId.trim()
        ? body.incidentId.trim()
        : undefined;

    const domainFilter =
      typeof body.domainFilter === "string" && VALID_DOMAINS.has(body.domainFilter)
        ? (body.domainFilter as RunbookDocument["domain"])
        : undefined;

    const topK =
      typeof body.topK === "number" && Number.isInteger(body.topK) && body.topK >= 1 && body.topK <= 10
        ? body.topK
        : 5;

    const client = OriginChainDBClient.fromEnv();
    const result = await runHybridGraphRag(client, {
      query,
      incidentId,
      domainFilter,
      topK,
    });

    return NextResponse.json(result);
  } catch (err) {
    const message = err instanceof Error ? err.message : "Unexpected pipeline execution failure";
    return NextResponse.json({ error: message }, { status: 500 });
  }
}
