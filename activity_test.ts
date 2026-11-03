import { DatabaseSync } from "node:sqlite";
import { assertEquals } from "@std/assert";

import { Activity } from "./activity.ts";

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
  } as Pick<D1Database, "exec" | "prepare">;
  return { db, d1 };
}

interface Row extends Record<string, unknown> {
  name: string;
  topic_name: string;
  updated_at: string;
}

Deno.test("should create once the topic_activity table and index on construction", () => {
  const { db, d1 } = createDb();
  {
    const _ = new Activity({}, { db: d1 });
    const result = db.prepare(
      "SELECT name FROM sqlite_schema WHERE type = 'table'",
    ).all<Row>();
    assertEquals(result.map(({ name }) => name), ["topic_activity"]);
  }
  {
    const _ = new Activity({}, { db: d1 });
    const result = db.prepare(
      "SELECT name FROM sqlite_schema WHERE type = 'table'",
    ).all<Row>();
    assertEquals(result.map(({ name }) => name), ["topic_activity"]);
  }
});

Deno.test("should upsert topic activity on update", async () => {
  const { db, d1 } = createDb();
  const activity = new Activity({}, { db: d1 });

  await activity.update({ topic: "foo" });
  await activity.update({ topic: "foo" });
  await activity.update({ topic: "bar" });

  const result = db.prepare(
    "SELECT topic_name, updated_at FROM topic_activity ORDER BY topic_name",
  ).all<Row>();
  assertEquals(result.length, 2);
  assertEquals(result[0].topic_name, "bar");
  assertEquals(result[1].topic_name, "foo");
});

Deno.test("should find recently active topics with the default filter", async () => {
  const { db, d1 } = createDb();
  const activity = new Activity({}, { db: d1 });

  await activity.update({ topic: "fresh" });
  db.exec(
    `INSERT INTO topic_activity (topic_name, created_at, updated_at)
     VALUES ('stale', '2000-01-01 00:00:00', '2000-01-01 00:00:00')`,
  );

  const found = await activity.findTopics();
  assertEquals(found, [{ topic: "fresh" }]);
});

Deno.test("should find topics with a caller-supplied cutoff", async () => {
  const { db, d1 } = createDb();
  const activity = new Activity({}, { db: d1 });

  await activity.update({ topic: "foo" });
  db.exec(
    `INSERT INTO topic_activity (topic_name, created_at, updated_at)
     VALUES ('stale', '2000-01-01 00:00:00', '2000-01-01 00:00:00')`,
  );

  const all = await activity.findTopics({
    where: { updated_at: { gte: "2000-01-01 00:00:00" } },
  });
  assertEquals(all.length, 2);

  const none = await activity.findTopics({
    where: { updated_at: { gte: "9999-01-01 00:00:00" } },
  });
  assertEquals(none, []);
});

Deno.test("should honor the recentWindowMs option", async () => {
  const { db, d1 } = createDb();
  {
    const activity = new Activity(
      { recentWindowMs: 60 * 60 * 1000 },
      { db: d1 },
    );
    await activity.update({ topic: "old" });
  }
  db.exec(
    `UPDATE topic_activity SET updated_at = datetime('now', '-1 hour')`,
  );

  {
    const activity = new Activity({ recentWindowMs: 1000 }, { db: d1 });
    assertEquals(await activity.findTopics(), []);
  }

  {
    const activity = new Activity(
      { recentWindowMs: 2 * 60 * 60 * 1000 },
      { db: d1 },
    );
    assertEquals(await activity.findTopics(), [{ topic: "old" }]);
  }
});
