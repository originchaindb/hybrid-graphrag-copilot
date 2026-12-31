/**
 * Idempotent multi-modal seeding script (`npm run seed`) for OriginChainDB.
 * Populates:
 *   1. SQL tables & transactional rows (`support_accounts`, `active_incidents`)
 *   2. Elasticsearch-compatible index mapping & runbook docs (`es/runbooks`)
 *   3. HNSW vector embeddings & filterable metadata (`vector/runbooks_vec`)
 *   4. Cypher graph topology (`:Incident`, `:Service`, `:AFFECTS`, `:DEPENDS_ON`)
 *   5. Durable multi-model CDC replication slot (`copilot_graphrag_slot`)
 */

import { OriginChainDBClient } from "./client";
import {
  ACTIVE_INCIDENTS,
  computeDeterministicEmbedding,
  EMBEDDING_DIM,
  INCIDENT_AFFECTS,
  RUNBOOKS,
  SERVICE_DEPENDENCIES,
  SERVICE_NODES,
  SUPPORT_ACCOUNTS,
} from "./dataset";

export interface SeedSummary {
  mode: "live" | "demo";
  sqlAccountsSeeded: number;
  sqlIncidentsSeeded: number;
  esDocumentsSeeded: number;
  vectorPointsSeeded: number;
  graphNodesSeeded: number;
  graphEdgesSeeded: number;
  cdcSlotName: string;
}

export const RUNBOOKS_ES_MAPPING = {
  mappings: {
    properties: {
      id: { type: "keyword" },
      title: { type: "text" },
      domain: { type: "keyword" },
      severity: { type: "keyword" },
      status: { type: "keyword" },
      error_codes: { type: "keyword" },
      target_service: { type: "keyword" },
      updated_at: { type: "date" },
      summary: { type: "text" },
      body: { type: "text" },
    },
  },
};

export async function seedOriginChainDB(client: OriginChainDBClient): Promise<SeedSummary> {
  // 1. SQL DDL + Idempotent transactional upserts
  await client.sqlExec(`CREATE TABLE IF NOT EXISTS support_accounts (
    account_id TEXT PRIMARY KEY,
    account_name TEXT NOT NULL,
    sla_plan TEXT NOT NULL,
    response_target_minutes INTEGER NOT NULL,
    account_status TEXT NOT NULL,
    annual_contract_usd INTEGER NOT NULL,
    compliance_profile TEXT NOT NULL
  )`);

  await client.sqlExec(`CREATE TABLE IF NOT EXISTS active_incidents (
    incident_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    error_code TEXT NOT NULL,
    severity TEXT NOT NULL,
    status TEXT NOT NULL,
    entry_service TEXT NOT NULL,
    region_group TEXT NOT NULL,
    opened_at TEXT NOT NULL,
    symptom_summary TEXT NOT NULL
  )`);

  for (const acct of SUPPORT_ACCOUNTS) {
    await client.sqlExec(
      `INSERT INTO support_accounts (
        account_id, account_name, sla_plan, response_target_minutes,
        account_status, annual_contract_usd, compliance_profile
      ) VALUES ($1, $2, $3, $4, $5, $6, $7)
      ON CONFLICT (account_id) DO UPDATE SET
        account_name = EXCLUDED.account_name,
        sla_plan = EXCLUDED.sla_plan,
        response_target_minutes = EXCLUDED.response_target_minutes,
        account_status = EXCLUDED.account_status,
        annual_contract_usd = EXCLUDED.annual_contract_usd,
        compliance_profile = EXCLUDED.compliance_profile`,
      [
        acct.account_id,
        acct.account_name,
        acct.sla_plan,
        acct.response_target_minutes,
        acct.account_status,
        acct.annual_contract_usd,
        acct.compliance_profile,
      ],
    );
  }

  for (const inc of ACTIVE_INCIDENTS) {
    await client.sqlExec(
      `INSERT INTO active_incidents (
        incident_id, account_id, error_code, severity, status,
        entry_service, region_group, opened_at, symptom_summary
      ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
      ON CONFLICT (incident_id) DO UPDATE SET
        account_id = EXCLUDED.account_id,
        error_code = EXCLUDED.error_code,
        severity = EXCLUDED.severity,
        status = EXCLUDED.status,
        entry_service = EXCLUDED.entry_service,
        region_group = EXCLUDED.region_group,
        opened_at = EXCLUDED.opened_at,
        symptom_summary = EXCLUDED.symptom_summary`,
      [
        inc.incident_id,
        inc.account_id,
        inc.error_code,
        inc.severity,
        inc.status,
        inc.entry_service,
        inc.region_group,
        inc.opened_at,
        inc.symptom_summary,
      ],
    );
  }

  // 2. Elasticsearch-compatible index mapping & BM25 documents
  try {
    await client.esPutIndex("runbooks", RUNBOOKS_ES_MAPPING);
  } catch (err) {
    // 400 resource_already_exists_exception is expected on idempotent re-runs
    const msg = err instanceof Error ? err.message : "";
    if (!msg.includes("already_exists") && !msg.includes("400") && !msg.includes("409")) {
      throw err;
    }
  }

  for (const doc of RUNBOOKS) {
    await client.esPutDoc("runbooks", doc.id, { ...doc });
  }

  // 3. HNSW vector points + metadata filter pushdown attributes
  for (const doc of RUNBOOKS) {
    const embedding = computeDeterministicEmbedding(
      `${doc.title} ${doc.error_codes.join(" ")} ${doc.target_service} ${doc.summary} ${doc.body}`,
    );
    await client.vectorPut("runbooks_vec", {
      id: doc.id,
      embedding,
      dim: EMBEDDING_DIM,
      metric: "cosine",
      metadata: {
        title: doc.title,
        domain: doc.domain,
        severity: doc.severity,
        status: doc.status,
        target_service: doc.target_service,
      },
    });
  }

  // 4. Cypher graph nodes (:Service, :Incident) and relationships (:DEPENDS_ON, :AFFECTS)
  for (const svc of SERVICE_NODES) {
    await client.cypherQuery(
      `MERGE (s:Service {id: $id})
       SET s.name = $name,
           s.layer = $layer,
           s.owner_team = $owner_team,
           s.health_state = $health_state,
           s.p99_latency_ms = $p99_latency_ms,
           s.recent_change = $recent_change`,
      { ...svc },
    );
  }

  for (const inc of ACTIVE_INCIDENTS) {
    await client.cypherQuery(
      `MERGE (i:Incident {id: $id})
       SET i.error_code = $error_code,
           i.severity = $severity,
           i.status = $status`,
      {
        id: inc.incident_id,
        error_code: inc.error_code,
        severity: inc.severity,
        status: inc.status,
      },
    );
  }

  for (const dep of SERVICE_DEPENDENCIES) {
    await client.cypherQuery(
      `MATCH (a:Service {id: $from_service}), (b:Service {id: $to_service})
       MERGE (a)-[r:DEPENDS_ON]->(b)
       SET r.call_mode = $call_mode`,
      { ...dep },
    );
  }

  for (const aff of INCIDENT_AFFECTS) {
    await client.cypherQuery(
      `MATCH (i:Incident {id: $incident_id}), (s:Service {id: $service_id})
       MERGE (i)-[:AFFECTS]->(s)`,
      { ...aff },
    );
  }

  // 5. Durable multi-model CDC replication slot
  const slotName = "copilot_graphrag_slot";
  await client.cdcCreateSlot({
    name: slotName,
    from: "earliest",
    snapshot: false,
    models: ["sql", "vector", "graph", "fulltext"],
    ifNotExists: true,
  });

  return {
    mode: client.mode,
    sqlAccountsSeeded: SUPPORT_ACCOUNTS.length,
    sqlIncidentsSeeded: ACTIVE_INCIDENTS.length,
    esDocumentsSeeded: RUNBOOKS.length,
    vectorPointsSeeded: RUNBOOKS.length,
    graphNodesSeeded: SERVICE_NODES.length + ACTIVE_INCIDENTS.length,
    graphEdgesSeeded: SERVICE_DEPENDENCIES.length + INCIDENT_AFFECTS.length,
    cdcSlotName: slotName,
  };
}

async function main(): Promise<void> {
  const client = OriginChainDBClient.fromEnv();
  if (client.mode === "demo") {
    console.log(
      "[OriginChainDB Seed] OC_URL / OC_TOKEN not set — running dry-run verification against Instant Demo Mode.",
    );
    console.log(
      "[OriginChainDB Seed] Set OC_URL and OC_TOKEN from your OriginChainDB Connect dialog to seed a live database.",
    );
  } else {
    console.log(`[OriginChainDB Seed] Connected in Live Mode to ${client.url}`);
  }

  const summary = await seedOriginChainDB(client);
  console.log("[OriginChainDB Seed] Completed idempotent 4-modality + CDC seed:");
  console.log(`  - Mode:                 ${summary.mode.toUpperCase()}`);
  console.log(`  - SQL accounts:         ${summary.sqlAccountsSeeded}`);
  console.log(`  - SQL active incidents: ${summary.sqlIncidentsSeeded}`);
  console.log(`  - ES BM25 runbooks:     ${summary.esDocumentsSeeded}`);
  console.log(`  - HNSW vector points:   ${summary.vectorPointsSeeded} (dim=${EMBEDDING_DIM}, cosine)`);
  console.log(`  - Cypher graph nodes:   ${summary.graphNodesSeeded}`);
  console.log(`  - Cypher graph edges:   ${summary.graphEdgesSeeded}`);
  console.log(`  - Durable CDC slot:     ${summary.cdcSlotName}`);
}

const isDirectExecution =
  typeof process !== "undefined" &&
  Array.isArray(process.argv) &&
  process.argv[1]?.endsWith("seed.ts");

if (isDirectExecution) {
  main().catch((err) => {
    console.error("[OriginChainDB Seed] Failed:", err);
    process.exit(1);
  });
}
