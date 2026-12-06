import { assert, assertEquals } from "@std/assert";
import { SingleTopicUseCase } from "./single_topic_use_case.ts";
import { DatabaseSync } from "node:sqlite";
import { stub } from "@std/testing/unstable-stub";
import { SubscriberSingleTopic } from "./subscriber.ts";
import { Publisher } from "./publisher.ts";

const topicName = "/test";

function createEnv(): {
  ctx: DurableObjectState;
  db: DatabaseSync;
  registryDb: DatabaseSync;
  env: Env;
} {
  const db = new DatabaseSync(":memory:");
  const sql = {
    exec: (query: string, ...bindings: any[]) => {
      const rows: any[] = db.prepare(query).all(...bindings);
      return { toArray: () => rows };
    },
  };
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
  } as unknown as Env;
  const ctx = {
    id: { name: topicName },
    storage: { sql },
  } as unknown as DurableObjectState;
  return { db, registryDb, ctx, env };
}

const STEP_TIMEOUT = 250;
function createReader(stream: ReadableStream) {
  return stream.pipeThrough(
    new TextDecoderStream() as unknown as ReadableWritablePair<
      string,
      Uint8Array<ArrayBufferLike>
    >,
  ).getReader();
}

function readChunk(
  reader: ReadableStreamDefaultReader<string>,
  label = "a frame",
): Promise<ReadableStreamReadResult<string>> {
  const deferred = Promise.withResolvers<ReadableStreamReadResult<string>>();
  const timer: ReturnType<typeof setTimeout> = setTimeout(() => {
    deferred.reject(new Error(`timed out waiting for ${label}`));
  }, STEP_TIMEOUT);
  reader.read()
    .then(deferred.resolve, deferred.reject)
    .finally(() => clearTimeout(timer));
  return deferred.promise;
}

const createPostRequest = (data: Array<[string, string]> = []) =>
  new Request("http://localhost/", {
    method: "POST",
    body: new URLSearchParams([["topic", topicName], ...data]),
    headers: { "content-type": "application/x-www-form-urlencoded" },
  });

Deno.test("should subscribe from now", async (_t) => {
  const { ctx, env } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  await useCase.fetch(createPostRequest([["data", "before"]]));

  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}`),
  );
  const reader = createReader(response.body);

  await useCase.fetch(createPostRequest([["data", "after1"]]));
  await useCase.fetch(createPostRequest([["data", "after2"]]));

  assert((await readChunk(reader, "frame 1")).value.includes("data: after1"));
  assert((await readChunk(reader, "frame 2")).value.includes("data: after2"));
});

Deno.test("should subscribe from the earliest update", async (_t) => {
  const { ctx, env } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  await useCase.fetch(createPostRequest([["data", "before1"]]));
  await useCase.fetch(createPostRequest([["data", "before2"]]));

  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}&lastEventId=earliest`),
  );
  const reader = createReader(response.body);

  await useCase.fetch(createPostRequest([["data", "after1"]]));

  assert((await readChunk(reader, "frame 1")).value.includes("data: before1"));
  assert((await readChunk(reader, "frame 2")).value.includes("data: before2"));
  assert((await readChunk(reader, "frame 3")).value.includes("data: after1"));
});

Deno.test("should subscribe from an specific update (built-in id)", async (_t) => {
  const { ctx, env } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  const spyResponse = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}`),
  );
  const spyReader = createReader(spyResponse.body);

  await useCase.fetch(createPostRequest([["data", "x1"]]));
  await useCase.fetch(createPostRequest([["data", "x2"]]));
  await useCase.fetch(createPostRequest([["data", "x3"]]));

  await readChunk(spyReader, "frame 1");
  const [_, id] = (await readChunk(spyReader, "frame 2")).value.match(
    /id: ([\S]+)/,
  );

  const response = await useCase.fetch(
    new Request(
      `http://localhost/?match=${topicName}&lastEventId=${
        encodeURIComponent(id)
      }`,
    ),
  );
  const reader = createReader(response.body);
  assert((await readChunk(reader, "frame 3")).value.includes("data: x3"));
});

Deno.test("should subscribe from an specific update (custom id)", async (_t) => {
  const { ctx, env } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  const eventId = "magic-potato-1";
  await useCase.fetch(createPostRequest([["data", "x1"]]));
  await useCase.fetch(createPostRequest([["data", "x2"], ["id", eventId]]));
  await useCase.fetch(createPostRequest([["data", "x3"]]));

  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}&lastEventId=${eventId}`),
  );
  const reader = createReader(response.body);
  assert((await readChunk(reader, "frame 1")).value.includes("data: x3"));
});

Deno.test("should subscribe from now if the specific update is unknown", async (_t) => {
  const { ctx, env } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  const eventId = "magic-potato-1";
  await useCase.fetch(createPostRequest([["data", "x1"]]));
  await useCase.fetch(createPostRequest([["data", "x2"]]));

  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}&lastEventId=${eventId}`),
  );
  const reader = createReader(response.body);

  await useCase.fetch(createPostRequest([["data", "x3"]]));
  await useCase.fetch(createPostRequest([["data", "x4"]]));

  assert((await readChunk(reader, "frame 1")).value.includes("data: x3"));
  assert((await readChunk(reader, "frame 2")).value.includes("data: x4"));
});

Deno.test("should not receive private updates if not authorized", async (_t) => {
  const { ctx, env } = createEnv();
  using _ = stub(
    SubscriberSingleTopic.prototype,
    "isAuthorized",
    async () => false,
  );
  const useCase = new SingleTopicUseCase(ctx, env);

  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}`),
  );
  const reader = createReader(response.body);

  await useCase.fetch(createPostRequest([["data", "x1"], ["private", "on"]]));
  await useCase.fetch(createPostRequest([["data", "x2"]]));

  assert((await readChunk(reader, "frame 1")).value.includes("data: x2"));
});

Deno.test("should receive private updates if authorized", async (_t) => {
  const { ctx, env } = createEnv();
  using _ = stub(
    SubscriberSingleTopic.prototype,
    "isAuthorized",
    async () => true,
  );
  const useCase = new SingleTopicUseCase(ctx, env);

  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}`),
  );
  const reader = createReader(response.body);

  await useCase.fetch(createPostRequest([["data", "x1"], ["private", "on"]]));
  await useCase.fetch(createPostRequest([["data", "x2"]]));

  assert((await readChunk(reader, "frame 1")).value.includes("data: x1"));
  assert((await readChunk(reader, "frame 2")).value.includes("data: x2"));
});

Deno.test("should unsubscribe if stream closes", async (_t) => {
  const { ctx, env } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  const ctrl = new AbortController();
  {
    const response = await useCase.fetch(
      new Request(`http://localhost/?match=${topicName}`, {
        signal: ctrl.signal,
      }),
    );
    const _ = createReader(response.body);
  }

  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}`),
  );
  const reader = createReader(response.body);

  assertEquals(useCase.subscribers.size, 2);
  ctrl.abort(new Error("Bye"));

  await useCase.fetch(createPostRequest([["data", "x1"]]));

  assert((await readChunk(reader, "frame 1")).value.includes("data: x1"));
  assertEquals(useCase.subscribers.size, 1);
});

Deno.test("should record topic activity on successful publish", async (_t) => {
  const { ctx, env, registryDb } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  const response = await useCase.fetch(createPostRequest([["data", "x1"]]));

  assertEquals(response.status, 200);
  assertEquals(
    response.headers.get("content-type"),
    "text/plain; charset=utf-8",
  );
  assert((await response.text()).startsWith("#"));
  const recorded = registryDb.prepare(
    "SELECT topic FROM topic_meta",
  ).all();
  assertEquals(recorded, [{ topic: topicName }]);
});

Deno.test("should not record topic activity on unauthorized publish", async (_t) => {
  const { ctx, env, registryDb } = createEnv();
  using _stub = stub(
    Publisher.prototype,
    "isAuthorized",
    async () => false,
  );
  const useCase = new SingleTopicUseCase(ctx, env);

  const response = await useCase.fetch(createPostRequest([["data", "x1"]]));

  assertEquals(response.status, 401);
  const recorded = registryDb.prepare(
    "SELECT topic FROM topic_meta",
  ).all();
  assertEquals(recorded, []);
});

Deno.test("should not record topic activity on malformed publish", async (_t) => {
  const { ctx, env, registryDb } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  const response = await useCase.fetch(
    new Request("http://localhost/", {
      method: "POST",
      body: new URLSearchParams([["topic", topicName], ["data", "x1"]]),
      headers: { "content-type": "text/plain" },
    }),
  );

  assertEquals(response.status, 400);
  const recorded = registryDb.prepare(
    "SELECT topic FROM topic_meta",
  ).all();
  assertEquals(recorded, []);
});

Deno.test("should record the update id in the topic ledger", async (_t) => {
  const { ctx, env, registryDb } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  const response = await useCase.fetch(createPostRequest([["data", "x1"]]));

  assertEquals(response.status, 200);
  const recorded = registryDb.prepare(
    "SELECT first_update_id, last_update_id, publication_count FROM topic_meta",
  ).all();
  assertEquals(recorded.length, 1);
  assertEquals(recorded[0].first_update_id !== null, true);
  assertEquals(recorded[0].first_update_id, recorded[0].last_update_id);
  assertEquals(recorded[0].publication_count, 1);
});

Deno.test("should record a subscription from the original matchers on connect", async (_t) => {
  const { ctx, env, registryDb } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  const originalUrl =
    `http://hub.example.com/.well-known/mercure?match=${topicName}&lastEventId=earliest`;
  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}`, {
      headers: {
        "x-mercure-subscriber-id": "XYZ",
        "x-mercure-original-url": originalUrl,
      },
    }),
  );
  createReader(response.body);

  const recorded = registryDb.prepare(
    "SELECT topic, match, match_type, subscriber_id, started_at, ended_at FROM subscription",
  ).all();
  assertEquals(recorded, [{
    topic: topicName,
    match: topicName,
    match_type: "exact",
    subscriber_id: "XYZ",
    started_at: recorded[0].started_at,
    ended_at: null,
  }]);
});

Deno.test("should record only the original matchers that match this topic on fan-out", async (_t) => {
  const { ctx, env, registryDb } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);
  const originalUrl = "http://hub.example.com/.well-known/mercure" +
    "?match=%2Ftest&match=other&match_urlpattern=%2F%3Aid&match_urlpattern=%2Fother";
  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${encodeURIComponent(topicName)}`, {
      headers: {
        "x-mercure-subscriber-id": "XYZ",
        "x-mercure-original-url": originalUrl,
      },
    }),
  );
  createReader(response.body);

  const recorded = registryDb.prepare(
    "SELECT topic, match, match_type FROM subscription ORDER BY match_type",
  ).all();
  assertEquals(recorded, [
    { topic: topicName, match: topicName, match_type: "exact" },
    { topic: topicName, match: "/:id", match_type: "urlpattern" },
  ]);
});

Deno.test("should record a subscription with a generated id when the request is not stamped", async (_t) => {
  const { ctx, env, registryDb } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}`),
  );
  createReader(response.body);

  const recorded = registryDb.prepare(
    "SELECT subscriber_id, ended_at FROM subscription",
  ).all();
  assertEquals(recorded.length, 1);
  assert((recorded[0].subscriber_id as string).length === 26);
  assertEquals(recorded[0].ended_at, null);
});

Deno.test("should end the subscription when the stream closes", async (_t) => {
  const { ctx, env, registryDb } = createEnv();
  const useCase = new SingleTopicUseCase(ctx, env);

  const ctrl = new AbortController();
  const response = await useCase.fetch(
    new Request(`http://localhost/?match=${topicName}`, {
      headers: { "x-mercure-subscriber-id": "XYZ" },
      signal: ctrl.signal,
    }),
  );
  createReader(response.body);
  const recorded = registryDb.prepare(
    "SELECT match, match_type, subscriber_id FROM subscription WHERE ended_at IS NULL",
  ).all();
  assertEquals(recorded, [{
    match: topicName,
    match_type: "exact",
    subscriber_id: "XYZ",
  }]);

  ctrl.abort(new Error("Bye"));
  await new Promise((resolve) => setTimeout(resolve, 0));

  const closed = registryDb.prepare(
    "SELECT match, match_type, subscriber_id FROM subscription WHERE ended_at IS NOT NULL",
  ).all();
  assertEquals(closed, [{
    match: topicName,
    match_type: "exact",
    subscriber_id: "XYZ",
  }]);
});
