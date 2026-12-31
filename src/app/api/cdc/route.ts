import { OriginChainDBClient } from "@/engine/client";
import { DEMO_CDC_EVENTS } from "@/engine/dataset";

export const dynamic = "force-dynamic";

export async function GET(request: Request) {
  const client = OriginChainDBClient.fromEnv();
  const encoder = new TextEncoder();

  const stream = new ReadableStream<Uint8Array>({
    async start(controller) {
      const sendFrame = (event: string, id: string, payload: unknown) => {
        const chunk = `event: ${event}\nid: ${id}\ndata: ${JSON.stringify(payload)}\n\n`;
        controller.enqueue(encoder.encode(chunk));
      };

      if (client.mode === "live") {
        try {
          for await (const ev of client.cdcStream({
            slot: "copilot_graphrag_slot",
            models: ["sql", "fulltext", "vector", "graph"],
            heartbeatMs: 15_000,
            signal: request.signal,
          })) {
            sendFrame("change", ev.cursor, ev);
          }
        } catch {
          // Client disconnected or stream closed cleanly
        } finally {
          try {
            controller.close();
          } catch {
            // Already closed
          }
        }
        return;
      }

      // Instant Demo Mode: emit simulated real-time LSN ticks every 3.5s until client disconnects
      let tick = 0;
      let baseLsn = 482916;
      const timer = setInterval(() => {
        if (request.signal.aborted) {
          clearInterval(timer);
          return;
        }
        const template = DEMO_CDC_EVENTS[tick % DEMO_CDC_EVENTS.length]!;
        const nextLsn = baseLsn + tick;
        const cursor = `${String(nextLsn).padStart(12, "0")}:0000`;
        tick += 1;
        try {
          sendFrame("change", cursor, {
            cursor,
            lsn: nextLsn,
            op_index: 0,
            ts_micros: Date.now() * 1000,
            tx_id: `tx-demo-${nextLsn}`,
            model: template.model,
            op: template.op,
            collection: template.collection,
            record_id: template.record_id,
            payload: template.payload,
          });
        } catch {
          clearInterval(timer);
        }
      }, 3500);

      request.signal.addEventListener("abort", () => {
        clearInterval(timer);
        try {
          controller.close();
        } catch {
          // Already closed
        }
      });
    },
  });

  return new Response(stream, {
    headers: {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
    },
  });
}
