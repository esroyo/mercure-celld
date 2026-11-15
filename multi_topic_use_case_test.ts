import { assert, assertEquals } from "@std/assert";
import { MultiTopicUseCase } from "./multi_topic_use_case.ts";

const enc = new TextEncoder();

function createUpstream(frames: string[]): ReadableStream<Uint8Array> {
  return new ReadableStream({
    start(controller) {
      for (const frame of frames) controller.enqueue(enc.encode(frame));
      controller.close();
    },
  });
}

function createResponse(frames: string[]): Response {
  return new Response(createUpstream(frames), {
    headers: { "content-type": "text/event-stream" },
  });
}

type DoFetch = { name: string; request: Request };

function createEnv(
  handle: (name: string) => Response,
): { fetches: DoFetch[]; env: Env } {
  const fetches: DoFetch[] = [];
  const env = {
    SINGLE_TOPIC_USE_CASE: {
      idFromName: (name: string) => ({ name }),
      get: (id: { name: string }) => ({
        fetch: (request: Request) => {
          fetches.push({ name: id.name, request });
          return handle(id.name);
        },
      }),
    },
  } as unknown as Env;
  return { fetches, env };
}

Deno.test("should wire exactly one connect per unique match", async () => {
  const { fetches, env } = createEnv(() =>
    createResponse(["id: 1\ndata: hi\n\n"])
  );
  const useCase = new MultiTopicUseCase({}, env);
  const response = await useCase.fetch(
    new Request("http://localhost/?match=a&match=b"),
  );

  const subscriber = Array.from(useCase.subscribers)[0];
  assertEquals(subscriber.connected.size, subscriber.topics.length);
  assertEquals(response.headers.get("content-type"), "text/event-stream");
  assertEquals(
    fetches.map((fetch) => fetch.name),
    ["a", "b"],
    "should fetch single-topic DO once per unique match",
  );
});

Deno.test("should fail before wiring any connect when a single-topic DO response is not ok", async () => {
  const { env } = createEnv((name) =>
    name === "b"
      ? new Response("topic broke", { status: 503 })
      : createResponse(["id: 1\ndata: a\n\n"])
  );
  const useCase = new MultiTopicUseCase({}, env);
  const response = await useCase.fetch(
    new Request("http://localhost/?match=a&match=b"),
  );

  assertEquals(response.status, 503);
  assertEquals(useCase.subscribers.size, 0);
});

Deno.test("should fail before wiring any connect when there is a network error", async () => {
  const { env } = createEnv((name) => {
    if (name === "b") throw new TypeError("Network request failed");
    return createResponse(["id: 1\ndata: a\n\n"]);
  });
  const useCase = new MultiTopicUseCase({}, env);
  const response = await useCase.fetch(
    new Request("http://localhost/?match=a&match=b"),
  );

  assertEquals(response.status, 502);
  assertEquals(useCase.subscribers.size, 0);
});

Deno.test("should forward headers, method, signal and match param to single-topic DO fetches", async () => {
  const { fetches, env } = createEnv(() => createResponse([]));
  const useCase = new MultiTopicUseCase({}, env);
  const controller = new AbortController();
  const request = new Request("http://localhost/sub?match=a&match=b", {
    headers: { "authorization": "Bearer token" },
    method: "GET",
    signal: controller.signal,
  });
  await useCase.fetch(request);
  const [subscriber] = Array.from(useCase.subscribers.entries())[0];

  assertEquals(fetches.length, 2);
  fetches.forEach((fetch, idx) => {
    assertEquals(
      new URL(fetch.request.url).searchParams.get("match"),
      subscriber.topics[idx].match,
    );
    assertEquals(
      fetch.request.headers.get("authorization"),
      "Bearer token",
    );
    assertEquals(fetch.request.method, "GET");
    // Deno reconstructs the signal object through Request construction, so identity
    // is not preserved; the teardown contract is abort propagation.
    assert(!fetch.request.signal.aborted);
  });

  controller.abort();
  await new Promise<void>((resolve) => queueMicrotask(() => resolve()));
  fetches.forEach((fetch) => {
    assertEquals(fetch.request.signal.aborted, true);
  });
});
