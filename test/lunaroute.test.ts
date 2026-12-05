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

test("LunaRoute serves the live catalog and routes unfamiliar IDs verbatim", async () => {
  const settings = config();
  const models = {
    object: "list",
    data: [{ id: "namespace/new-model", context_window: 123_456, capabilities: { vision: true } }],
  };
  const gateway = createGateway(settings, {
    fetch: async (request) => {
      expect(request.headers.get("authorization")).toBe("Bearer lr_test");
      if (request.method === "GET") {
        expect(request.url).toBe("https://gw.lunaroute.com/v1/models");
        return Response.json(models);
      }
      expect(request.url).toBe("https://gw.lunaroute.com/v1/chat/completions");
      expect(await request.json()).toMatchObject({ model: "namespace/new-model" });
      return Response.json({ id: "chat_ok", choices: [] });
    },
    logger: { log() {} },
  });
  const url = "http://localhost/v1/models";
  expect((await gateway.fetch(new Request(url))).status).toBe(401);
  const headers = { authorization: "Bearer local-test", "content-type": "application/json" };
  const catalog = await gateway.fetch(new Request(url, { headers }));
  expect(await catalog.json()).toEqual(models);
  const completion = await gateway.fetch(
    new Request("http://localhost/v1/chat/completions", {
      method: "POST",
      headers,
      body: JSON.stringify({ ...chat, model: models.data[0]?.id }),
    }),
  );
  expect(completion.status).toBe(200);
});

test("LunaRoute preserves multipart inference bodies and upstream errors", async () => {
  const form = new FormData();
  form.set("model", "whisper-large-v3");
  form.set("file", new Blob([new Uint8Array([0, 255, 10])], { type: "audio/wav" }), "clip.wav");
  const gateway = createGateway(config(), {
    fetch: async (request) => {
      expect(request.url).toBe("https://gw.lunaroute.com/v1/audio/transcriptions");
      expect(request.headers.get("authorization")).toBe("Bearer lr_test");
      const received = await request.formData();
      const file = received.get("file");
      if (!(file instanceof Blob)) throw new Error("Missing audio");
      expect(received.get("model")).toBe("whisper-large-v3");
      expect(new Uint8Array(await file.arrayBuffer())).toEqual(new Uint8Array([0, 255, 10]));
      return Response.json(
        { error: { code: "audio_lanes_exhausted" } },
        {
          status: 429,
          headers: { "retry-after": "1" },
        },
      );
    },
    logger: { log() {} },
  });
  const response = await gateway.fetch(
    new Request("http://localhost/v1/audio/transcriptions", {
      method: "POST",
      headers: { authorization: "Bearer local-test" },
      body: form,
    }),
  );
  expect(response.status).toBe(429);
  expect(response.headers.get("retry-after")).toBe("1");
  expect(await response.json()).toEqual({ error: { code: "audio_lanes_exhausted" } });
});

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
