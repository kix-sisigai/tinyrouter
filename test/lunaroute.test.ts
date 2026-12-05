import { expect, test } from "bun:test";
import { parseConfig } from "../src/config.ts";
import { Metrics } from "../src/metrics.ts";
import { createAdapters } from "../src/providers/index.ts";
import { Router } from "../src/router.ts";
import { createGateway } from "../src/server.ts";

const profile = await Bun.file(new URL("../tinyrouter.lunaroute.yaml", import.meta.url)).text();
const config = () => parseConfig(profile, { LUNAROUTE_API_KEY: "lr_test", TINYROUTER_API_KEY: "local-test" });
const chat = {
  model: "glm-5.3",
  messages: [{ role: "user" as const, content: "Hello" }],
};

test("LunaRoute recovers from transient failures and forwards the stream", async () => {
  const settings = config();
  const waits: number[] = [];
  const frames = 'data: {"id":"ok","choices":[]}\n\ndata: [DONE]\n\n';
  let calls = 0;
  const router = new Router(
    settings,
    createAdapters(settings),
    new Metrics(),
    async (request) => {
      expect(request.url).toBe("https://gw.lunaroute.com/v1/chat/completions");
      expect(request.headers.get("authorization")).toBe("Bearer lr_test");
      expect(await request.json()).toEqual({ ...chat, stream: true });
      calls += 1;
      if (calls === 1) throw new TypeError("connection reset");
      if (calls === 2) return new Response(null, { status: 503 });
      if (calls === 3) return new Response(null, { status: 429, headers: { "retry-after": "60" } });
      if (calls === 4) return new Response(null);
      return new Response(frames, { headers: { "content-type": "text/event-stream" } });
    },
    async (ms) => {
      waits.push(ms);
    },
  );

  const result = await router.route({ ...chat, stream: true }, new AbortController().signal);
  expect(result.attempts.map(({ outcome }) => outcome)).toEqual([
    "retry",
    "retry",
    "retry",
    "retry",
    "success",
  ]);
  expect(waits[2]).toBe(60_000);
  expect(await result.response.text()).toBe(frames);
});

test("LunaRoute bounds retry waits and returns Retry-After to the client", async () => {
  const settings = config();
  settings.routing.startup_timeout_ms = 1000;
  let calls = 0;
  const gateway = createGateway(settings, {
    fetch: async () => {
      calls += 1;
      return new Response(null, { status: 429, headers: { "retry-after": "60" } });
    },
    logger: { log() {} },
  });

  const response = await gateway.fetch(
    new Request("http://localhost/v1/chat/completions", {
      method: "POST",
      headers: { authorization: "Bearer local-test" },
      body: JSON.stringify(chat),
    }),
  );
  expect(response.status).toBe(429);
  expect(response.headers.get("retry-after")).toBe("60");
  expect(calls).toBe(1);
});

test("LunaRoute ends a 429 without Retry-After", async () => {
  const settings = config();
  let calls = 0;
  const router = new Router(settings, createAdapters(settings), new Metrics(), async () => {
    calls += 1;
    return Response.json({ error: { message: "Spend cap reached" } }, { status: 429 });
  });

  await expect(router.route(chat, new AbortController().signal)).rejects.toMatchObject({
    status: 429,
    message: "Spend cap reached",
  });
  expect(calls).toBe(1);
});

test("LunaRoute stops after ten failed attempts", async () => {
  const settings = config();
  let calls = 0;
  const router = new Router(
    settings,
    createAdapters(settings),
    new Metrics(),
    async () => {
      calls += 1;
      return new Response(null, { status: 503 });
    },
    async () => {},
  );

  await expect(router.route(chat, new AbortController().signal)).rejects.toMatchObject({ status: 503 });
  expect(calls).toBe(10);
});

test("LunaRoute cancels a stalled first body before retrying a Responses call", async () => {
  const settings = config();
  const provider = settings.providers.lunaroute;
  if (provider === undefined) throw new Error("Missing LunaRoute provider");
  provider.timeout_ms = 50;
  settings.routing.backoff_initial_ms = 0;
  settings.routing.backoff_max_ms = 0;
  let cancelled = false;
  let calls = 0;
  const router = new Router(settings, createAdapters(settings), new Metrics(), async (request) => {
    expect(request.url).toBe("https://gw.lunaroute.com/v1/responses");
    expect(await request.json()).toEqual({ model: "glm-5.3", input: "Hello" });
    calls += 1;
    if (calls > 1) return Response.json({ id: "resp_ok", output: [] });
    return new Response(
      new ReadableStream({
        cancel() {
          cancelled = true;
        },
      }),
    );
  });

  const result = await router.serve(
    { endpoint: "responses", body: { model: "glm-5.3", input: "Hello" } },
    new AbortController().signal,
  );
  expect(result.attempts[0]?.errorType).toBe("provider_timeout_error");
  expect(await result.response.json()).toEqual({ id: "resp_ok", output: [] });
  expect(calls).toBe(2);
  expect(cancelled).toBe(true);
});
