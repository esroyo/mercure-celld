import { assert, assertEquals } from "@std/assert";
import { DatabaseSync } from "node:sqlite";

import { PatternTopicUseCase } from "./pattern_topic_use_case.ts";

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

type DoCall = { name: string; request: Request };

function createEnv(handle: (name: string) => Response): {
  calls: DoCall[];
  activityDb: DatabaseSync;
  env: Env;
} {
  const calls: DoCall[] = [];
  const activityDb = new DatabaseSync(":memory:");
  const env = {
    DB: {
      exec: (query: string) => {
        activityDb.exec(query);
      },
      prepare: (query: string) => ({
        bind: (...bindings: unknown[]) => ({
          all: async () => ({
            results: activityDb.prepare(query).all(...bindings),
          }),
          run: async () => activityDb.prepare(query).run(...bindings),
        }),
      }),
    },
    SINGLE_TOPIC_USE_CASE: {
      idFromName: (name: string) => ({ name }),
      get: (id: { name: string }) => ({
        fetch: (request: Request) => {
          calls.push({ name: id.name, request });
          return handle(id.name);
        },
      }),
    },
  } as unknown as Env;
  return { calls, activityDb, env };
}

function seedTopic(activityDb: DatabaseSync, topic: string, at?: string) {
  activityDb.prepare(
    at
      ? `INSERT INTO topic_activity (topic_name, created_at, updated_at)
           VALUES (?, '${at}', '${at}')`
      : "INSERT INTO topic_activity (topic_name) VALUES (?)",
  ).run(topic);
}

const createRequest = (pattern: string, lastEventId?: string) =>
  new Request(
    `http://localhost/?match_urlpattern=${pattern}` +
      (lastEventId ? `&last_event_id=${lastEventId}` : ""),
  );

Deno.test.each([
  ["earliest", "earliest"],
  ["specific id", "abc-1"],
])(
  "should immediately subscribe to pattern-matching active topics when replaying (%s)",
  async (_desc, lastEventId) => {
    const { calls, activityDb, env } = createEnv(() =>
      createResponse(["id: 1\ndata: hi\n\n"])
    );
    const useCase = new PatternTopicUseCase(
      { id: { name: "pattern" } },
      env,
    );
    seedTopic(activityDb, "/books/1");
    seedTopic(activityDb, "/authors/2");

    const response = await useCase.fetch(
      createRequest("/books/*", lastEventId),
    );
    const [candidateUrl] = calls.map((call) => new URL(call.request.url));
    const [subscriber] = Array.from(useCase.subscribers);

    assertEquals(response.status, 200);
    assertEquals(response.headers.get("content-type"), "text/event-stream");
    assertEquals(calls.map((call) => call.name), ["/books/1"]);
    assertEquals(candidateUrl.searchParams.get("match"), "/books/1");
    assertEquals(subscriber.connected.size, 1);
  },
);

Deno.test("should not fetch active topics immediately when subscribing from now", async () => {
  const { calls, activityDb, env } = createEnv(() =>
    createResponse(["id: 1\ndata: hi\n\n"])
  );
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(activityDb, "/books/1");
  seedTopic(activityDb, "/authors/2");

  const response = await useCase.fetch(
    createRequest("/books/*"),
  );
  const [subscriber] = Array.from(useCase.subscribers);

  assertEquals(response.status, 200);
  assertEquals(response.headers.get("content-type"), "text/event-stream");
  assertEquals(calls.length, 0);
  assertEquals(useCase.subscribers.size, 1);
  assertEquals(subscriber.connected.size, 0);
});

Deno.test("should ignore stale topic activity when replaying", async () => {
  const { calls, activityDb, env } = createEnv(() => createResponse([]));
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(activityDb, "/books/1");
  seedTopic(activityDb, "/books/0", "2000-01-01 00:00:00");

  await useCase.fetch(createRequest("/books/*", "earliest"));

  assertEquals(calls.map((call) => call.name), ["/books/1"]);
});

Deno.test("should not fetch active topics when none match the urlpattern", async () => {
  const { calls, activityDb, env } = createEnv(() => createResponse([]));
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(activityDb, "/books/1");

  const response = await useCase.fetch(
    createRequest("/authors/*", "earliest"),
  );

  assertEquals(calls.length, 0);
  assertEquals(response.status, 200);
  assertEquals(useCase.subscribers.size, 1);
});

Deno.test("should propagate a failing single-topic response before wiring any connect", async () => {
  const { calls, activityDb, env } = createEnv((name) =>
    name === "/books/9"
      ? new Response("topic broke", { status: 503 })
      : createResponse(["id: 1\ndata: a\n\n"])
  );
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(activityDb, "/books/1");
  seedTopic(activityDb, "/books/9");

  const response = await useCase.fetch(
    createRequest("/books/*", "earliest"),
  );

  assertEquals(calls.length, 2);
  assertEquals(response.status, 503);
  assertEquals(useCase.subscribers.size, 0);
});

Deno.test("should fail before wiring any connect when there is a network error", async () => {
  const { activityDb, env } = createEnv((name) => {
    if (name === "/books/9") {
      throw new TypeError("Network request failed");
    }
    return createResponse(["id: 1\ndata: a\n\n"]);
  });
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(activityDb, "/books/1");
  seedTopic(activityDb, "/books/9");

  const response = await useCase.fetch(
    createRequest("/books/*", "earliest"),
  );

  assertEquals(response.status, 502);
  assertEquals(useCase.subscribers.size, 0);
});

Deno.test("should forward headers, method, signal and match param to single-topic DO fetches", async () => {
  const { calls, activityDb, env } = createEnv(() => createResponse([]));
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(activityDb, "/books/1");

  const controller = new AbortController();
  const request = new Request(
    "http://localhost/sub?match_urlpattern=/books/*&last_event_id=earliest",
    {
      headers: { "authorization": "Bearer token" },
      method: "GET",
      signal: controller.signal,
    },
  );
  await useCase.fetch(request);
  const [call] = calls;
  const callUrl = new URL(call.request.url);

  assertEquals(calls.length, 1);
  assertEquals(callUrl.searchParams.get("match"), "/books/1");
  assertEquals(callUrl.searchParams.get("match_urlpattern"), null);
  assertEquals(callUrl.searchParams.get("last_event_id"), "earliest");
  assertEquals(call.request.headers.get("authorization"), "Bearer token");
  assertEquals(call.request.method, "GET");
  // Deno reconstructs the signal object through Request construction, so identity
  // is not preserved; the teardown contract is abort propagation.
  assert(!call.request.signal.aborted);

  controller.abort();
  await new Promise((resolve) => setTimeout(resolve, 0));
  assertEquals(call.request.signal.aborted, true);
});

Deno.test("should unsubscribe if stream closes", async () => {
  const { activityDb, env } = createEnv(() => createResponse([]));
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(activityDb, "/books/1");

  const response = await useCase.fetch(
    createRequest("/books/*", "earliest"),
  );
  const reader = response.body.getReader();

  assertEquals(useCase.subscribers.size, 1);
  await reader.cancel();
  await new Promise((resolve) => setTimeout(resolve, 0));
  assertEquals(useCase.subscribers.size, 0);
});
