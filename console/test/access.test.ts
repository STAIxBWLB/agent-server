import { expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createPlugin } from "../plugin.ts";

const token = "fixture-bearer";
const accessClientId = "fixture-client-id";
const accessClientSecret = "fixture-client-secret";
const pair = { accessClientId, accessClientSecret };
const idFile = "ASRV_ACCESS_CLIENT_ID_FILE";
const secretFile = "ASRV_ACCESS_CLIENT_SECRET_FILE";
const context = { home: "", log() {} };

function safe(value: unknown) {
  for (const credential of [accessClientId, accessClientSecret, token]) {
    expect(JSON.stringify(value)).not.toContain(credential);
  }
}

for (const configured of [true, false]) {
  const mode = configured ? "with Access" : "without Access";
  const credentials = configured ? pair : {};

  test(`uses the bearer ${mode} on every route`, async () => {
    const requests: string[] = [];
    using server = Bun.serve({
      hostname: "127.0.0.1", port: 0,
      fetch({ url, headers, method }) {
        requests.push(method + " " + new URL(url).pathname);
        if (headers.get("Authorization") !== "Bearer " + token
          || headers.get("CF-Access-Client-Id") !== (configured ? accessClientId : null)
          || headers.get("CF-Access-Client-Secret") !== (configured ? accessClientSecret : null)) {
          return new Response(null, { status: 401 });
        }
        return Response.json({ jobs: {}, items: [], hits: [], nodes: [], edges: [] });
      },
    });
    const plugin = createPlugin({ endpoint: server.url.origin + "/prefix", token,
      project: "fixture", vault: "fixture", ...credentials });
    const provider = await plugin.open(context);
    const snapshots = await Promise.all(["system", "inbox", "search", "lineage"].map(panel =>
      provider.snapshot({ panel, after: 0, q: "fixture", ref: "test" })));
    for (const snapshot of snapshots) expect(snapshot.error).toBeUndefined();
    expect(requests.sort()).toEqual([
      "GET /prefix/v1/lineage", "GET /prefix/v1/proposals", "GET /prefix/v1/proposals",
      "GET /prefix/v1/status", "GET /prefix/v1/status", "POST /prefix/v1/search",
    ]);
    safe([plugin.manifest, provider.assets, snapshots]);
  });

  for (const panel of ["system", "lineage"]) {
    test(`rejects a reflected bearer in ${panel} ${mode}`, async () => {
      const bearer = `${token}"\\suffix`;
      using server = Bun.serve({
        hostname: "127.0.0.1", port: 0,
        fetch({ url, headers }) {
          const authorization = headers.get("Authorization");
          return new URL(url).pathname === "/v1/lineage"
            ? Response.json({ nodes: [{ ref: authorization?.slice("Bearer ".length) }], edges: [] })
            : Response.json({ error: "denied", cause: authorization }, { status: 403 });
        },
      });
      const provider = await createPlugin({ endpoint: server.url.origin, token: bearer, ...credentials }).open(context);
      const result = await provider.snapshot({ panel, after: 0, ref: "test" });
      expect(result.error).toBe("unauthorized");
      expect(result.nextStep).toContain("ASRV_TOKEN_FILE");
      safe(result);
    });
  }

  test(`handles HTML and JSON 403 responses ${mode}`, async () => {
    const denied = { error: "forbidden", cause: "Project access denied.", nextStep: "Check project permissions." };
    using server = Bun.serve({
      hostname: "127.0.0.1", port: 0,
      fetch({ url }) {
        return new URL(url).pathname === "/v1/status"
          ? new Response("<html>Forbidden</html>", { status: 403, headers: { "Content-Type": "text/html" } })
          : Response.json(denied, { status: 403 });
      },
    });
    const provider = await createPlugin({ endpoint: server.url.origin, token, ...credentials }).open(context);
    const html = await provider.snapshot({ panel: "system", after: 0 });
    if (configured) {
      expect(html.error).toBe("unauthorized");
      expect(html.nextStep).toContain(idFile);
      expect(html.nextStep).toContain(secretFile);
    } else {
      expect(html).toMatchObject({ error: "api_error", cause: "The Agent server returned HTTP 403." });
    }
    const json = await provider.snapshot({ panel: "lineage", after: 0, ref: "test" });
    expect(json).toMatchObject(denied);
    safe([html, json]);
  });
}

test("open rejects partial or invalid Access credentials without disclosing values", async () => {
  for (const options of [{ accessClientId }, { accessClientSecret },
    { ...pair, accessClientId: " " }, { ...pair, accessClientSecret: accessClientSecret + "\ninvalid" }]) {
    const plugin = createPlugin({ endpoint: "https://example.invalid", token, ...options });
    const message = await plugin.open(context).then(() => "", error => String(error));
    expect(message).toContain(idFile);
    expect(message).toContain(secretFile);
    safe(message);
  }
});

test("Access redirects give auth guidance and never reach the login destination", async () => {
  let redirects = 0;
  using server = Bun.serve({
    hostname: "127.0.0.1", port: 0,
    fetch(req) {
      if (new URL(req.url).pathname === "/login") {
        redirects++;
        return Response.json({});
      }
      return new Response(null, { status: 302, headers: { Location: "/login" } });
    },
  });
  for (const options of [{}, pair]) {
    const provider = await createPlugin({ endpoint: server.url.origin, token, ...options }).open(context);
    const result = await provider.snapshot({ panel: "system", after: 0 });
    expect(result.error).toBe("unauthorized");
    expect(result.nextStep).toContain(idFile);
    expect(result.nextStep).toContain(secretFile);
    safe(result);
  }
  expect(redirects).toBe(0);
});

test("a double-slash prefix cannot change where credentials are sent", async () => {
  let otherRequests = 0;
  using other = Bun.serve({
    hostname: "127.0.0.1", port: 0,
    fetch() { otherRequests++; return Response.json({}); },
  });
  using server = Bun.serve({
    hostname: "127.0.0.1", port: 0,
    fetch() { return Response.json({ jobs: { queued: 2 } }); },
  });
  const endpoint = server.url.origin + "//" + other.url.host;
  const provider = await createPlugin({ endpoint, token, ...pair }).open(context);
  expect(await provider.snapshot({ panel: "system", after: 0 })).toMatchObject({ jobs: { queued: 2 } });
  expect(otherRequests).toBe(0);
});

test("HTTP 401 and unreadable responses remain distinct", async () => {
  using server = Bun.serve({
    hostname: "127.0.0.1", port: 0,
    fetch(req) {
      return new Response(accessClientSecret, { status: new URL(req.url).pathname === "/v1/status" ? 401 : 200 });
    },
  });
  const provider = await createPlugin({ endpoint: server.url.origin, token, ...pair }).open(context);
  const denied = await provider.snapshot({ panel: "system", after: 0 });
  const invalid = await provider.snapshot({ panel: "search", after: 0, q: "test" });
  expect(denied.error).toBe("unauthorized");
  expect(invalid.error).toBe("transport_error");
  safe([denied, invalid]);
});

test("reflected credentials stay out of errors and lineage snapshots", async () => {
  using server = Bun.serve({
    hostname: "127.0.0.1", port: 0,
    fetch(req) {
      return new URL(req.url).pathname === "/v1/lineage"
        ? Response.json({ nodes: [{ ref: "prefix:" + accessClientSecret }], edges: [] })
        : Response.json({ error: "denied", cause: accessClientId, nextStep: accessClientSecret }, { status: 403 });
    },
  });
  const logs: string[] = [];
  const provider = await createPlugin({ endpoint: server.url.origin, token, ...pair })
    .open({ home: "", log(line) { logs.push(line); } });
  for (const panel of ["system", "inbox", "lineage"]) {
    const result = await provider.snapshot({ panel, after: 0, ref: "test" });
    safe([result, logs]);
    expect(result.error).toBeDefined();
  }
});

test("default open trims files and rejects missing, unreadable or blank credentials", async () => {
  const dir = await mkdtemp(join(tmpdir(), "asrv-console-"));
  try {
    const file = async (name: string, value: string) => {
      const target = join(dir, name);
      await writeFile(target, "  " + value + "\r\n");
      return target;
    };
    const bearer = await file("bearer", token);
    const id = await file("client", accessClientId);
    const secret = await file("secret", accessClientSecret);
    const blank = await file("empty", "");
    using server = Bun.serve({
      hostname: "127.0.0.1", port: 0,
      fetch({ headers }) {
        if (headers.get("Authorization") !== "Bearer " + token) return new Response(null, { status: 401 });
        const client = headers.get("CF-Access-Client-Id");
        const credential = headers.get("CF-Access-Client-Secret");
        if (client === null && credential === null) return Response.json({ jobs: { queued: 1 } });
        return client === accessClientId && credential === accessClientSecret
          ? Response.json({ jobs: { queued: 3 } }) : new Response(null, { status: 401 });
      },
    });
    // A fresh process isolates the default export from the test runner's environment.
    const run = async (files: Record<string, string>) => {
      const child = Bun.spawn([process.execPath, "-e", `
        import plugin from ${JSON.stringify(join(import.meta.dir, "../plugin.ts"))};
        try {
          const provider = await plugin.open({ home: "", log: console.log });
          console.log(JSON.stringify(await provider.snapshot({ panel: "system", after: 0 })));
        } catch (error) { console.log(String(error)); }
      `], { cwd: dir, env: { HOME: dir, ASRV_TOKEN_FILE: bearer, ASRV_ENDPOINT: server.url.origin, ...files },
        stdout: "pipe", stderr: "pipe" });
      const output = await child.stdout.text();
      const errors = await child.stderr.text();
      expect(await child.exited).toBe(0);
      safe([output, errors]);
      expect(errors).toBe("");
      return output;
    };
    const files = { [idFile]: id, [secretFile]: secret };
    expect(JSON.parse(await run({}))).toMatchObject({ jobs: { queued: 1 } });
    expect(JSON.parse(await run(files))).toMatchObject({ jobs: { queued: 3 } });
    expect(await run({ ...files, ASRV_TOKEN_FILE: blank })).toContain("ASRV_TOKEN_FILE");
    for (const key of [idFile, secretFile]) {
      for (const invalid of [undefined, "", blank, join(dir, "absent")]) {
        const inputs = { ...files };
        if (invalid === undefined) delete inputs[key];
        else inputs[key] = invalid;
        const message = await run(inputs);
        expect(message).toContain(idFile);
        expect(message).toContain(secretFile);
        expect(message).not.toContain(dir);
      }
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
