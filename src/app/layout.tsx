import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "OriginChainDB Hybrid GraphRAG Copilot — 4 Databases in 1 Unified Engine",
  description:
    "Reference 4-in-1 Hybrid GraphRAG application replacing PostgreSQL, Elasticsearch, Vector DB, Neo4j, and CDC glue with one OriginChainDB instance.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
