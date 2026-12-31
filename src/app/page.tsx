import { OriginChainDBClient } from "@/engine/client";
import { COPILOT_PRESETS } from "@/engine/dataset";
import { runHybridGraphRag } from "@/engine/hybrid-graphrag";
import { CopilotDashboard } from "@/components/CopilotDashboard";

export const dynamic = "force-dynamic";

export default async function HomePage() {
  const client = OriginChainDBClient.fromEnv();
  const initialPreset = COPILOT_PRESETS[0]!;
  const initialResult = await runHybridGraphRag(client, {
    query: initialPreset.query,
    incidentId: initialPreset.incidentId,
    topK: 4,
    rrfK: 60,
  });

  return <CopilotDashboard initialResult={initialResult} presets={COPILOT_PRESETS} />;
}
