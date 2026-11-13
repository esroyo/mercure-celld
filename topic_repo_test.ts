import { DatabaseSync } from "node:sqlite";
import { assertEquals } from "@std/assert";
import { monotonicUlid, ulid } from "@jsr/std__ulid";

import { TopicRepo } from "./topic_repo.ts";

function createDb() {
  const db = new DatabaseSync(":memory:");
  const d1 = {
    exec: (query: string) => {
      db.exec(query);
    },
    prepare: (query: string) => ({
      bind: (...bindings: any[]) => ({
        all: async () => ({
          results: db.prepare(query).all(...bindings),
        }),
        run: async () => db.prepare(query).run(...bindings),
      }),
    }),
  } as unknown as Pick<D1Database, "exec" | "prepare">;
  return { db, d1 };
}

Deno.test("should create the topic_meta table and index once", () => {
  const { db, d1 } = createDb();
  {
    const _ = new TopicRepo({ db: d1 });
    const result = db.prepare(
      "SELECT name, type FROM sqlite_schema WHERE type IN ('table','index') AND name NOT LIKE 'sqlite_%' ORDER BY name",
    ).all();
    assertEquals(result.map(({ name }) => name), [
      "idx_topic_meta_last_update_id",
      "topic_meta",
    ]);
  }
  {
    const _ = new TopicRepo({ db: d1 });
    const result = db.prepare(
      "SELECT name, type FROM sqlite_schema WHERE type IN ('table','index') AND name NOT LIKE 'sqlite_%' ORDER BY name",
    ).all();
    assertEquals(result.map(({ name }) => name), [
      "idx_topic_meta_last_update_id",
      "topic_meta",
    ]);
  }
});

Deno.test("should upsert the topic ledger row on record", async () => {
  const { db, d1 } = createDb();
  const topicRepo = new TopicRepo({ db: d1 });

  const foo1 = ulid();
  const foo2 = ulid();
  const bar = ulid();
  await topicRepo.record({ topic: "foo", updateId: foo1 });
  await topicRepo.record({ topic: "foo", updateId: foo2 });
  await topicRepo.record({ topic: "bar", updateId: bar });

  const result = db.prepare(
    "SELECT topic, first_update_id, last_update_id, publication_count FROM topic_meta ORDER BY topic",
  ).all();
  assertEquals(result.length, 2);
  assertEquals(result[0], {
    topic: "bar",
    first_update_id: bar,
    last_update_id: bar,
    publication_count: 1,
  });
  assertEquals(result[1], {
    topic: "foo",
    first_update_id: foo1,
    last_update_id: foo2,
    publication_count: 2,
  });
});

Deno.test("should find topics with retained publications regardless of age", async () => {
  const { db, d1 } = createDb();
  const topicRepo = new TopicRepo({ db: d1 });

  await topicRepo.record({ topic: "fresh", updateId: ulid() });
  db.exec(
    `INSERT INTO topic_meta (topic, first_update_id, last_update_id, publication_count)
     VALUES ('old', '${ulid(0)}', '${ulid(0)}', 3)`,
  );

  const found = await topicRepo.find();
  assertEquals(
    found.map(({ topic }) => topic),
    ["old", "fresh"],
  );
});

Deno.test("should not find topics without retained publications", async () => {
  const { db, d1 } = createDb();
  const topicRepo = new TopicRepo({ db: d1 });

  await topicRepo.record({ topic: "foo", updateId: ulid() });
  await topicRepo.release({ topic: "foo", count: 1, firstUpdateId: null });

  assertEquals(await topicRepo.find(), []);
});

Deno.test("should find topics with a caller-supplied cutoff", async () => {
  const { d1 } = createDb();
  const topicRepo = new TopicRepo({ db: d1 });

  const old = ulid(0);
  await topicRepo.record({ topic: "foo", updateId: old });
  await topicRepo.record({ topic: "bar", updateId: ulid() });

  const none = await topicRepo.find({
    where: { last_update_id: { gte: "9999" } },
  });
  assertEquals(none, []);

  const oldThen = await topicRepo.find({
    where: { last_update_id: { gte: old } },
  });
  assertEquals(
    oldThen.map(({ topic }) => topic),
    ["foo", "bar"],
  );

  const strictlyAfter = await topicRepo.find({
    where: { last_update_id: { gt: old } },
  });
  assertEquals(
    strictlyAfter.map(({ topic }) => topic),
    ["bar"],
  );
});

Deno.test("should release publications, keeping the topic active", async () => {
  const { db, d1 } = createDb();
  const topicRepo = new TopicRepo({ db: d1 });

  const first = monotonicUlid();
  const middle = monotonicUlid();
  const last = monotonicUlid();
  await topicRepo.record({ topic: "foo", updateId: first });
  await topicRepo.record({ topic: "foo", updateId: middle });
  await topicRepo.record({ topic: "foo", updateId: last });

  await topicRepo.release({ topic: "foo", count: 1, firstUpdateId: middle });

  const result = db.prepare(
    "SELECT first_update_id, last_update_id, publication_count FROM topic_meta WHERE topic = 'foo'",
  ).all();
  assertEquals(result, [{
    first_update_id: middle,
    last_update_id: last,
    publication_count: 2,
  }]);
  assertEquals(await topicRepo.find(), [{
    topic: "foo",
    firstUpdateId: middle,
  }]);
});

Deno.test("should release down to an empty (inactive) topic", async () => {
  const { db, d1 } = createDb();
  const topicRepo = new TopicRepo({ db: d1 });

  await topicRepo.record({ topic: "foo", updateId: ulid() });
  await topicRepo.release({ topic: "foo", count: 1, firstUpdateId: null });

  const result = db.prepare(
    "SELECT first_update_id, last_update_id, publication_count FROM topic_meta WHERE topic = 'foo'",
  ).all();
  assertEquals(result, [{
    first_update_id: null,
    last_update_id: null,
    publication_count: 0,
  }]);
  assertEquals(await topicRepo.find(), []);
});

Deno.test("should clamp the ledger count at 1 when the report is larger than the publications", async () => {
  const { db, d1 } = createDb();
  const topicRepo = new TopicRepo({ db: d1 });

  const first = ulid();
  await topicRepo.record({ topic: "foo", updateId: first });
  await topicRepo.record({ topic: "foo", updateId: ulid() });

  await topicRepo.release({ topic: "foo", count: 5, firstUpdateId: "z" });

  const result = db.prepare(
    "SELECT publication_count, first_update_id, last_update_id FROM topic_meta WHERE topic = 'foo'",
  ).all();
  assertEquals(result, [{
    publication_count: 1,
    first_update_id: "z",
    last_update_id: "z",
  }]);
});
