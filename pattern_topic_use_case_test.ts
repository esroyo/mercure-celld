import { assert, assertEquals } from "@std/assert";
import { DatabaseSync } from "node:sqlite";
import { ulid } from "@jsr/std__ulid";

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

type DoFetch = { name: string; request: Request };

function createEnv(handle: (name: string) => Response): {
  fetches: DoFetch[];
  registryDb: DatabaseSync;
  env: Env;
} {
  const fetches: DoFetch[] = [];
  const registryDb = new DatabaseSync(":memory:");
  const env = {
    DB: {
      exec: (query: string) => {
        registryDb.exec(query);
      },
      prepare: (query: string) => ({
        bind: (...bindings: any[]) => ({
          all: async () => ({
            results: registryDb.prepare(query).all(...bindings),
          }),
          run: async () => registryDb.prepare(query).run(...bindings),
        }),
      }),
    },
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
  return { fetches, registryDb, env };
}

/**
 * Seeds the topic ledger. `atMs` defaults to "recent": absent, the topic is
 * stamped with a cutoff-breaching ULID; pass `0` for a stale topic.
 */
function seedTopic(registryDb: DatabaseSync, topic: string, atMs = Date.now()) {
  registryDb.prepare(
    `INSERT INTO topic_meta (topic, first_update_id, last_update_id, publication_count)
       VALUES (?, ?, ?, 1)`,
  ).run(topic, ulid(atMs), ulid(atMs + 1));
}

const createRequest = (pattern: string, lastEventId?: string) =>
  new Request(
    `http://localhost/?match_urlpattern=${pattern}` +
      (lastEventId ? `&last_event_id=${encodeURIComponent(lastEventId)}` : ""),
  );

Deno.test.each([
  ["earliest", "earliest"],
  ["specific id", "abc-1"],
])(
  "should immediately subscribe to pattern-matching active topics when subscribing with a resume point (%s)",
  async (_desc, lastEventId) => {
    const { fetches, registryDb, env } = createEnv(() =>
      createResponse(["id: 1\ndata: hi\n\n"])
    );
    const useCase = new PatternTopicUseCase(
      { id: { name: "pattern" } },
      env,
    );
    seedTopic(registryDb, "/books/1");
    seedTopic(registryDb, "/authors/2");

    const response = await useCase.fetch(
      createRequest("/books/*", lastEventId),
    );
    const [candidateUrl] = fetches.map((fetch) => new URL(fetch.request.url));
    const [subscriber] = Array.from(useCase.subscribers);

    assertEquals(response.status, 200);
    assertEquals(response.headers.get("content-type"), "text/event-stream");
    assertEquals(fetches.map((fetch) => fetch.name), ["/books/1"]);
    assertEquals(candidateUrl.searchParams.get("match"), "/books/1");
    assertEquals(subscriber.connected.size, 1);
  },
);

Deno.test("should not fetch active topics immediately when subscribing with no resume point", async () => {
  const { fetches, registryDb, env } = createEnv(() =>
    createResponse(["id: 1\ndata: hi\n\n"])
  );
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(registryDb, "/books/1");
  seedTopic(registryDb, "/authors/2");

  const response = await useCase.fetch(
    createRequest("/books/*"),
  );
  const [subscriber] = Array.from(useCase.subscribers);

  assertEquals(response.status, 200);
  assertEquals(response.headers.get("content-type"), "text/event-stream");
  assertEquals(fetches.length, 0);
  assertEquals(useCase.subscribers.size, 1);
  assertEquals(subscriber.connected.size, 0);
});

Deno.test("should ignore topics with no update after the resume point when replaying", async () => {
  const { fetches, registryDb, env } = createEnv(() => createResponse([]));
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(registryDb, "/books/1");
  seedTopic(registryDb, "/books/0", 0);

  const resumeId = ulid(Date.now() - 60 * 1000);
  await useCase.fetch(createRequest("/books/*", `#${resumeId}`));

  assertEquals(fetches.map((fetch) => fetch.name), ["/books/1"]);
});

Deno.test("should not fetch active topics when none match the urlpattern", async () => {
  const { fetches, registryDb, env } = createEnv(() => createResponse([]));
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(registryDb, "/books/1");

  const response = await useCase.fetch(
    createRequest("/authors/*", "earliest"),
  );

  assertEquals(fetches.length, 0);
  assertEquals(response.status, 200);
  assertEquals(useCase.subscribers.size, 1);
});

Deno.test("should propagate a failing single-topic response before wiring any connect", async () => {
  const { fetches, registryDb, env } = createEnv((name) =>
    name === "/books/9"
      ? new Response("topic broke", { status: 503 })
      : createResponse(["id: 1\ndata: a\n\n"])
  );
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(registryDb, "/books/1");
  seedTopic(registryDb, "/books/9");

  const response = await useCase.fetch(
    createRequest("/books/*", "earliest"),
  );

  assertEquals(fetches.length, 2);
  assertEquals(response.status, 503);
  assertEquals(useCase.subscribers.size, 0);
});

Deno.test("should fail before wiring any connect when there is a network error", async () => {
  const { registryDb, env } = createEnv((name) => {
    if (name === "/books/9") {
      throw new TypeError("Network request failed");
    }
    return createResponse(["id: 1\ndata: a\n\n"]);
  });
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(registryDb, "/books/1");
  seedTopic(registryDb, "/books/9");

  const response = await useCase.fetch(
    createRequest("/books/*", "earliest"),
  );

  assertEquals(response.status, 502);
  assertEquals(useCase.subscribers.size, 0);
});

Deno.test("should forward headers, method, signal and match param to single-topic DO fetches", async () => {
  const { fetches, registryDb, env } = createEnv(() => createResponse([]));
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(registryDb, "/books/1");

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
  const [fetchCall] = fetches;
  const fetchUrl = new URL(fetchCall.request.url);

  assertEquals(fetches.length, 1);
  assertEquals(fetchUrl.searchParams.get("match"), "/books/1");
  assertEquals(fetchUrl.searchParams.get("match_urlpattern"), null);
  assertEquals(fetchUrl.searchParams.get("last_event_id"), "earliest");
  assertEquals(fetchCall.request.headers.get("authorization"), "Bearer token");
  assertEquals(fetchCall.request.method, "GET");
  // Deno reconstructs the signal object through Request construction, so identity
  // is not preserved; the teardown contract is abort propagation.
  assert(!fetchCall.request.signal.aborted);

  controller.abort();
  await new Promise((resolve) => setTimeout(resolve, 0));
  assertEquals(fetchCall.request.signal.aborted, true);
});

Deno.test("should unsubscribe if stream closes", async () => {
  const { registryDb, env } = createEnv(() => createResponse([]));
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(registryDb, "/books/1");

  const response = await useCase.fetch(
    createRequest("/books/*", "earliest"),
  );
  const reader = response.body.getReader();

  assertEquals(useCase.subscribers.size, 1);
  await reader.cancel();
  await new Promise((resolve) => setTimeout(resolve, 0));
  assertEquals(useCase.subscribers.size, 0);
});

const createPostRequest = (topic: string) =>
  new Request("http://localhost/", {
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ topic }).toString(),
  });

Deno.test("should defer connecting subscribers to the published topic until a POST update arrives", async () => {
  const { fetches, registryDb, env } = createEnv(() => createResponse([]));
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(registryDb, "/books/1");

  await useCase.fetch(createRequest("/books/*"));
  const [subscriber] = Array.from(useCase.subscribers);
  assertEquals(subscriber.connected.size, 0);

  const response = await useCase.fetch(createPostRequest("/books/1"));
  const [fetchCall] = fetches;

  assertEquals(response.status, 204);
  assertEquals(fetches.length, 1);
  assertEquals(fetchCall.name, "/books/1");
  assertEquals(
    new URL(fetchCall.request.url).searchParams.get("match"),
    "/books/1",
  );
  assertEquals(subscriber.connected, new Set(["/books/1"]));
});

Deno.test("should not reconnect already-connected subscribers on POST", async () => {
  const { fetches, registryDb, env } = createEnv(() => createResponse([]));
  const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
  seedTopic(registryDb, "/books/1");

  await useCase.fetch(createRequest("/books/*", "earliest"));
  assertEquals(useCase.subscribers.size, 1);
  const fetchesBefore = fetches.length;

  const response = await useCase.fetch(createPostRequest("/books/1"));

  assertEquals(response.status, 204);
  assertEquals(fetches.length, fetchesBefore);
});

Deno.test.each([
  ["non-ok response", () => new Response("topic broke", { status: 503 })],
  ["network error", () => {
    throw new TypeError("Network request failed");
  }],
])(
  "should abort the failing subscriber and keep the others connected when a connect fails (%s)",
  async (_desc, fail) => {
    let fetchCount = 0;
    const { registryDb, env } = createEnv(() => {
      fetchCount++;
      if (fetchCount === 1) return fail();
      return createResponse(["id: 1\ndata: a\n\n"]);
    });
    const useCase = new PatternTopicUseCase({ id: { name: "pattern" } }, env);
    seedTopic(registryDb, "/books/9");

    await useCase.fetch(createRequest("/books/*"));
    await useCase.fetch(createRequest("/books/*"));
    assertEquals(useCase.subscribers.size, 2);

    const response = await useCase.fetch(createPostRequest("/books/9"));
    await new Promise((resolve) => setTimeout(resolve, 0));

    const [survivor] = Array.from(useCase.subscribers);
    assertEquals(response.status, 204);
    assertEquals(useCase.subscribers.size, 1);
    assertEquals(survivor.connected, new Set(["/books/9"]));
  },
);
