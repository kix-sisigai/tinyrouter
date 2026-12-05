import type { ProviderConfig } from "../config.ts";
import type { ChatCompletionRequest, ResponsesRequest } from "../types.ts";
import type { ProviderAdapter } from "./provider.ts";
import { joinUrl, parseProviderError, responseHeaders } from "./provider.ts";

function passthrough(response: Response, stream: boolean): Response {
  const contentType = stream ? "text/event-stream; charset=utf-8" : "application/json";
  return new Response(response.body, {
    status: response.status,
    headers: responseHeaders(contentType, response.headers),
  });
}

type OpenAIProviderConfig = Extract<ProviderConfig, { type: "openai" | "openai-compatible" }>;

export class OpenAICompatibleAdapter implements ProviderAdapter {
  readonly type: OpenAIProviderConfig["type"];
  readonly timeoutMs: number;

  constructor(
    readonly id: string,
    private readonly config: OpenAIProviderConfig,
  ) {
    this.type = config.type;
    this.timeoutMs = config.timeout_ms;
  }

  #headers(): Headers {
    const headers = new Headers(this.config.headers);
    if (this.config.api_key !== undefined) headers.set("authorization", `Bearer ${this.config.api_key}`);
    return headers;
  }

  #post(path: string, body: object, signal: AbortSignal): Request {
    const headers = this.#headers();
    headers.set("content-type", "application/json");
    return new Request(joinUrl(this.config.base_url, path), {
      method: "POST",
      headers,
      body: JSON.stringify(body),
      signal,
    });
  }

  createPassthroughRequest(
    request: Request,
    body: Uint8Array<ArrayBuffer> | undefined,
    signal: AbortSignal,
  ): Request {
    const { pathname, search } = new URL(request.url);
    const headers = this.#headers();
    for (const name of ["accept", "content-type", "idempotency-key"]) {
      const value = request.headers.get(name);
      if (value !== null) headers.set(name, value);
    }
    return new Request(joinUrl(this.config.base_url, pathname.slice("/v1/".length) + search), {
      method: request.method,
      headers,
      ...(body === undefined ? {} : { body }),
      redirect: "error",
      signal,
    });
  }

  createRequest(input: ChatCompletionRequest, model: string, signal: AbortSignal): Request {
    return this.#post("chat/completions", { ...input, model }, signal);
  }

  async normalizeResponse(
    response: Response,
    input: ChatCompletionRequest,
    _model: string,
  ): Promise<Response> {
    return passthrough(response, input.stream === true);
  }

  // Sent as the client sent it, with only the model replaced. A server that
  // does not implement /responses answers 404, which ends routing like any
  // other refusal.
  readonly responses = {
    createRequest: (input: ResponsesRequest, model: string, signal: AbortSignal): Request =>
      this.#post("responses", { ...input, model }, signal),
    normalizeResponse: (response: Response, input: ResponsesRequest): Response =>
      passthrough(response, input.stream === true),
  };

  parseError(response: Response) {
    return parseProviderError(response, this.id);
  }
}
