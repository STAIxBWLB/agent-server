import { afterAll, expect, test } from "bun:test";
import { registerConsoleConformance } from "@staix/agent-console/conformance";
import { createPlugin } from "../plugin.ts";

const token = "fixture-bearer";
const stub = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  fetch(request) {
    if (request.headers.get("Authorization") !== `Bearer ${token}`) return new Response(null, { status: 401 });
    const url = new URL(request.url);
    switch (url.pathname) {
      case "/v1/status":
        return Response.json({ jobs: { queued: 1, deadLetter: 2 }, vmemEnrichment: { state: "active", cause: "private-fixture" } });
      case "/v1/proposals":
        return Response.json({ items: [{
          id: url.searchParams.get("target") === "amem" ? 1 : 2, kind: url.searchParams.get("target") === "amem" ? "contradicts" : "infer-link",
          origin: "model-derived", status: "pending",
          producer: { createdAt: "2026-12-06T00:00:00Z" }, payload: { text: "private-fixture" },
        }] });
      case "/v1/search":
        return Response.json({ hits: [{
          entryId: "a".repeat(32), origin: "raw", snippet: "private-fixture",
          score: 0.5, scores: { lexical: 0.6, semantic: 0.7 },
        }] });
      case "/v1/lineage":
        return Response.json({ nodes: [{ ref: url.searchParams.get("ref") }], edges: [], boundary: true });
      default:
        return new Response(null, { status: 404 });
    }
  },
});
afterAll(() => stub.stop(true));
const plugin = createPlugin({ endpoint: stub.url.origin, token, project: "fixture/project", vault: "fixture" });
registerConsoleConformance(plugin);

test("projects only public-safe metadata to panels and inbox", async () => {
  const provider = await plugin.open({ home: "", log() {} });
  const search = await provider.snapshot({ panel: "search", after: 0, q: "fixture" });
  const lineage = await provider.snapshot({ panel: "lineage", after: 0, ref: "fixture/repo#1" });
  const system = await provider.snapshot({ panel: "system", after: 0 });
  const inbox = await provider.snapshot({ panel: "inbox", after: 0 });
  expect(search.hits).toMatchObject([{ kind: "raw", detail: "Score 0.5 · lexical 0.6 · semantic 0.7" }]);
  expect(lineage).toMatchObject({ nodes: [{ ref: "fixture/repo#1" }], boundary: true });
  expect(system).toMatchObject({ jobs: { queued: 1, deadLetter: 2 }, enrichment: "active" });
  expect(inbox.items).toMatchObject([{ kind: "contradicts" }, { kind: "infer-link" }, { group: "alert" }]);
  for (const secret of [token, "private-fixture"]) {
    expect(JSON.stringify([search, lineage, system, inbox])).not.toContain(secret);
    expect(provider.assets.js).not.toContain(secret);
  }
});
