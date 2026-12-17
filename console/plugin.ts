import { readFile, stat } from "node:fs/promises";
import type { ConsoleHost, ConsolePlugin, ConsoleProvider, InboxItem } from "@staix/agent-console/contract";

interface Options {
  endpoint: string;
  token: string;
  accessClientId?: string;
  accessClientSecret?: string;
  project?: string;
  vault?: string;
}

const manifest: ConsolePlugin["manifest"] = {
  api: 1,
  tool: "asrv",
  version: "0.7.3",
  title: "Agent server",
  panels: [
    { id: "note-search", title: "Search" },
    { id: "lineage", title: "Lineage" },
    { id: "system", title: "System" },
  ],
  capabilities: { inbox: true, search: true },
};

function panel(host: ConsoleHost) {
  const { ui } = host;
  const controls = ui.h("div", {});
  const results = ui.h("div", {});
  host.mount.append(controls, results);
  let active = "";
  let requested = false;
  let generation = 0;
  type Data = Record<string, unknown>;
  function render(data: Data) {
    if (data.error) {
      results.replaceChildren(ui.empty(String(data.cause ?? data.error), String(data.nextStep ?? "")));
    } else if (active === "note-search") {
      const hits = (data.hits ?? []) as Data[];
      results.replaceChildren(...hits.map((hit) => ui.row({
        title: String(hit.title), sub: String(hit.detail), chip: { text: String(hit.kind) },
        onOpen: () => host.navigate(host.tool, "lineage", { ref: String(hit.id) }),
      })));
    } else if (active === "lineage") {
      const nodes = (data.nodes ?? []) as { ref: string }[];
      const edges = (data.edges ?? []) as [number, number][];
      results.replaceChildren(
        ...(data.boundary ? [ui.h("p", {}, "Scope boundary reached.")] : []),
        ...(data.truncated ? [ui.h("p", {}, "Traversal limit reached.")] : []),
        ...nodes.map((node) => ui.h("div", {}, node.ref)),
        ...edges.map(([from, to]) => ui.h("div", {}, `${nodes[from]?.ref} → ${nodes[to]?.ref}`)),
      );
    } else if (active === "system") {
      const jobs = (data.jobs ?? {}) as Data;
      results.replaceChildren(
        ...Object.entries(jobs).map(([key, count]) => ui.h("p", {}, `${key}: ${count}`)),
        ui.h("p", {}, `Vault enrichment: ${data.enrichment ?? "unavailable"}`),
      );
    }
  }
  host.onSnapshot((data) => {
    if (!requested && active === "system") render(data);
  });
  async function load(input: Data) {
    const ticket = ++generation;
    requested = true;
    try {
      const data = await host.snapshot(input);
      if (ticket === generation) render(data);
    } catch {
      if (ticket === generation) render({ error: "Request failed. Check the server status." });
    } finally {
      if (ticket === generation) requested = false;
    }
  }
  return {
    show(id: string, params?: Record<string, string>) {
      active = id;
      generation++;
      requested = false;
      controls.replaceChildren();
      results.replaceChildren();
      if (id === "system") return;
      const key = id === "note-search" ? "q" : "ref";
      const field = ui.h("input", { "aria-label": id === "note-search" ? "Query" : "Reference",
        value: params?.[key] ?? "" });
      const form = ui.h("form", { onsubmit: (event: Event) => {
        event.preventDefault();
        void load({ [key]: (field as HTMLInputElement).value });
      } }, field, ui.h("button", { type: "submit" }, id === "note-search" ? "Search" : "Trace"));
      controls.append(form);
      if (params?.[key]) void load({ [key]: params[key] });
    },
    hide() { generation++; },
    destroy() { generation++; controls.remove(); results.remove(); },
  };
}

const PANEL = `export default ${panel.toString()};`;
const empty = { items: [], hits: [], total: 0 };
const transportFailure = {
  error: "transport_error",
  cause: "The Agent server could not be reached or its response was unreadable.",
  nextStep: "Check ASRV_ENDPOINT and the server status, then retry.",
};

const accessHelp = "Set both ASRV_ACCESS_CLIENT_ID_FILE and ASRV_ACCESS_CLIENT_SECRET_FILE to readable, nonempty service-token files.";
const authFailure = {
  error: "unauthorized",
  cause: "The Agent server refused authentication.",
  nextStep: `Check ASRV_TOKEN_FILE and the server permissions. Using Cloudflare Access? ${accessHelp}`,
};

function invalidAccess() {
  return new Error(`The Cloudflare Access service token is incomplete or invalid. ${accessHelp}`);
}

async function accessCredential(file: string): Promise<string> {
  try {
    const info = await stat(file);
    if (info.isFile() && info.size <= 2048) return await readFile(file, "utf8");
  } catch {
    // Never propagate filesystem errors containing credential paths.
  }
  throw invalidAccess();
}

function accessHeaders(options: Options): Record<string, string> {
  if (options.accessClientId === undefined && options.accessClientSecret === undefined) return {};
  const id = options.accessClientId?.trim();
  const secret = options.accessClientSecret?.trim();
  // Match the CLI's printable ASCII and size bounds after trimming.
  if (!id || !secret || !/^[!-~]{1,2048}$/.test(id) || !/^[!-~]{1,2048}$/.test(secret)) {
    throw invalidAccess();
  }
  return { "CF-Access-Client-Id": id, "CF-Access-Client-Secret": secret };
}

class RequestFailure extends Error {
  constructor(readonly details: { error: string; cause: string; nextStep: string }) {
    super(details.cause);
  }
}

function details(error: unknown) {
  return error instanceof RequestFailure ? error.details : transportFailure;
}

const MAX_INBOX_PAGES = 4;
const MAX_INBOX_ITEMS = 50;
const INBOX_TRUNCATED = "Proposal scan limit reached. Older pending proposals can hide other matches.";

type Proposal = { id: number; kind: string; status: string; origin: string; producer: { createdAt: string } };
type Hit = { entryId?: string; vaultId?: string; stem?: string; origin: string; score?: number;
  scores?: { lexical?: number; semantic?: number } };
type Status = { jobs?: Record<string, number>; vmemEnrichment?: { state: string } };

function openProvider(options: Options): ConsoleProvider {
  const access = accessHeaders(options);
  const base = new URL(options.endpoint);
  const loopback = ["127.0.0.1", "[::1]", "localhost"].includes(base.hostname);
  if ((base.protocol !== "https:" && !(loopback && base.protocol === "http:"))
      || base.username || base.password || base.search || base.hash || !options.token) {
    throw new Error("Invalid Agent server endpoint or bearer token. Configure ASRV_ENDPOINT and ASRV_TOKEN_FILE.");
  }
  const accessValues = Object.values(access);
  const sensitive = [options.token, ...accessValues].map(value => JSON.stringify(value).slice(1, -1));
  const prefix = base.pathname.replace(/\/$/, "");
  let deadLetterObserved: string | undefined;
  let truncatedObserved: string | undefined;
  async function request<T>(route: string, body?: Record<string, unknown>): Promise<T> {
    // Keep even a path prefix beginning with // on the configured origin.
    const response = await fetch(base.origin + prefix + route, {
      redirect: "error",
      headers: { Authorization: `Bearer ${options.token}`, ...access,
        ...(body ? { "Content-Type": "application/json" } : {}) },
      ...(body ? { method: "POST", body: JSON.stringify(body) } : {}),
      signal: AbortSignal.timeout(3_000),
    }).catch((error: unknown) => {
      // Bun rejects a redirect before a Response is available.
      if (error instanceof Error && "code" in error && error.code === "UnexpectedRedirect") {
        throw new RequestFailure(authFailure);
      }
      throw new RequestFailure(transportFailure);
    });
    if (response.status === 401) throw new RequestFailure(authFailure);
    const data = await response.json().catch(() => {
      if (response.status === 403 && accessValues.length) throw new RequestFailure(authFailure);
      if (response.ok) throw new RequestFailure(transportFailure);
      return null;
    });
    // An intermediary can echo headers in a JSON error or even a successful response.
    if (data !== null) {
      const json = JSON.stringify(data);
      if (sensitive.some(value => json.includes(value))) throw new RequestFailure(authFailure);
    }
    if (!response.ok) {
      const body = data as Record<string, unknown> | null;
      const field = (key: string, fallback: string) => {
        const text = body?.[key];
        return typeof text === "string" && text.trim() && text.length <= 1024 ? text : fallback;
      };
      throw new RequestFailure({
        error: field("error", "api_error"),
        cause: field("cause", `The Agent server returned HTTP ${response.status}.`),
        nextStep: field("nextStep", "Check the requested resource and server status."),
      });
    }
    return data as T;
  }
  const getStatus = () => request<Status>("/v1/status");

  async function proposals(target: string, scope?: string) {
    const items: InboxItem[] = [];
    if (!scope) return { items, truncated: false };
    let after = 0;
    for (let index = 0; index < MAX_INBOX_PAGES; index++) {
      const params = new URLSearchParams({ target, scope, status: "pending", limit: "50", afterId: String(after) });
      const page = await request<{ items: Proposal[]; nextAfterId: number | null }>(`/v1/proposals?${params}`);
      for (const item of page.items) {
        if (item.status !== "pending" || item.origin !== "model-derived"
            || !["consolidate", "contradicts", "infer-link"].includes(item.kind)
            || !Number.isSafeInteger(item.id) || !Number.isFinite(Date.parse(item.producer.createdAt))) continue;
        if (items.length === MAX_INBOX_ITEMS) return { items, truncated: true };
        items.push({
          id: `proposal:${item.id}`, kind: item.kind, title: `${item.kind} proposal #${item.id}`,
          at: item.producer.createdAt, group: "candidate", verbs: [],
          link: { panel: "lineage", params: { ref: `proposal:${item.id}` } },
        });
      }
      const next = page.nextAfterId;
      if (next == null) return { items, truncated: false };
      if (!Number.isSafeInteger(next) || next <= after || items.length === MAX_INBOX_ITEMS) break;
      after = next;
    }
    return { items, truncated: true };
  }

  const snapshot: ConsoleProvider["snapshot"] = async ({ panel, q, ref, limit }) => {
    try {
      if (panel === "search" || panel === "note-search") {
        if (typeof q !== "string" || !q.trim() || q.length > 1024) return empty;
        const size = typeof limit === "number" && Number.isInteger(limit) ? Math.max(1, Math.min(50, limit)) : 20;
        const result = await request<{ hits: Hit[] }>("/v1/search", { query: q, limit: size });
        const hits = result.hits.map((hit) => {
          const id = hit.entryId ? `mem:${hit.entryId}` : `vault:${hit.vaultId}:${hit.stem}`;
          const score = (value: number | undefined) => Number.isFinite(value) ? value : "unavailable";
          return { id, title: id, kind: hit.origin === "model-derived" ? "model-derived" : "raw",
            detail: `Score ${score(hit.score)} · lexical ${score(hit.scores?.lexical)} · semantic ${score(hit.scores?.semantic)}`,
            link: { panel: "lineage", params: { ref: id } } };
        });
        return { hits, total: hits.length };
      }
      if (panel === "lineage") {
        if (typeof ref !== "string" || !ref || ref.length > 4096) return { nodes: [], edges: [] };
        return await request(`/v1/lineage?${new URLSearchParams({ ref })}`);
      }
      if (panel === "system") {
        const status = await getStatus();
        const jobs = Object.fromEntries(["queued", "leased", "failed", "deadLetter"].map((key) =>
          [key, status.jobs?.[key] ?? 0]));
        return { jobs, enrichment: status.vmemEnrichment?.state ?? "unavailable" };
      }
      if (panel === "inbox") {
        const [amem, vmem, status] = await Promise.allSettled([
          proposals("amem", options.project),
          proposals("vmem", options.vault),
          getStatus(),
        ]);
        const items = [
          ...(amem.status === "fulfilled" ? amem.value.items : []),
          ...(vmem.status === "fulfilled" ? vmem.value.items : []),
        ];
        if (status.status === "fulfilled" && (status.value.jobs?.deadLetter ?? 0) > 0) {
          deadLetterObserved ??= new Date().toISOString();
          items.push({ id: "dead-letter", kind: "job", title: "Jobs in the dead-letter queue",
            at: deadLetterObserved, group: "alert", verbs: [], link: { panel: "system" } });
        } else if (status.status === "fulfilled") {
          deadLetterObserved = undefined;
        }
        const truncated = [amem, vmem].some((part) => part.status === "fulfilled" && part.value.truncated);
        if (truncated) {
          truncatedObserved ??= new Date().toISOString();
          items.push({ id: "proposal-scan-limit", kind: "proposal", title: INBOX_TRUNCATED,
            at: truncatedObserved, group: "alert", verbs: [], link: { panel: "system" } });
        } else {
          truncatedObserved = undefined;
        }
        const rejected = [amem, vmem, status].find((part) => part.status === "rejected");
        return { items, truncated, ...(rejected?.status === "rejected" ? details(rejected.reason) : {}) };
      }
    } catch (error) {
      return { ...empty, ...details(error) };
    }
    return {};
  };
  return {
    assets: { js: PANEL },
    snapshot,
    async action() { return { ok: false, error: "The Agent server console plugin is read-only. Review proposals with asrv proposals." }; },
  };
}

export function createPlugin(options: Options): ConsolePlugin {
  return { manifest, async open() { return openProvider(options); } };
}

export default {
  manifest,
  async open() {
    const file = process.env.ASRV_TOKEN_FILE;
    const idFile = process.env.ASRV_ACCESS_CLIENT_ID_FILE;
    const secretFile = process.env.ASRV_ACCESS_CLIENT_SECRET_FILE;
    if ((idFile === undefined) !== (secretFile === undefined)) throw invalidAccess();
    const token = file ? (await readFile(file, "utf8").catch(() => "")).trim() : "";
    return openProvider({
      endpoint: process.env.ASRV_ENDPOINT ?? "http://127.0.0.1:8796",
      token,
      accessClientId: idFile === undefined ? undefined : await accessCredential(idFile),
      accessClientSecret: secretFile === undefined ? undefined : await accessCredential(secretFile),
      project: process.env.ASRV_CONSOLE_AMEM_PROJECT,
      vault: process.env.ASRV_CONSOLE_VMEM_VAULT,
    });
  },
} satisfies ConsolePlugin;
