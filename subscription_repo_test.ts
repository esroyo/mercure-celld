import { DatabaseSync } from "node:sqlite";
import { assertEquals } from "@std/assert";

import { SubscriptionRepo } from "./subscription_repo.ts";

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

Deno.test("should create the subscription table and index once", () => {
  const { db, d1 } = createDb();
  {
    const _ = new SubscriptionRepo({ db: d1 });
    const result = db.prepare(
      "SELECT name, type FROM sqlite_schema WHERE type IN ('table','index') AND name NOT LIKE 'sqlite_%' ORDER BY name",
    ).all();
    assertEquals(result.map(({ name }) => name), [
      "idx_subscription_ended_at",
      "idx_subscription_subscriber_topic",
      "subscription",
    ]);
  }
  {
    const _ = new SubscriptionRepo({ db: d1 });
    const result = db.prepare(
      "SELECT name, type FROM sqlite_schema WHERE type IN ('table','index') AND name NOT LIKE 'sqlite_%' ORDER BY name",
    ).all();
    assertEquals(result.map(({ name }) => name), [
      "idx_subscription_ended_at",
      "idx_subscription_subscriber_topic",
      "subscription",
    ]);
  }
});

Deno.test("should record active subscriptions with a percent-encoded mercure id", async () => {
  const { db, d1 } = createDb();
  const subscriptions = new SubscriptionRepo({ db: d1 });

  await subscriptions.start({
    topic: "foo",
    match: "https://example.com/bar?baz=qux",
    matchType: "exact",
    subscriberId: "XYZ",
  });

  const result = db.prepare(
    "SELECT topic, match, match_type, subscriber_id FROM subscription",
  ).all();
  assertEquals(result.length, 1);
  assertEquals(result[0].topic, "foo");
  assertEquals(result[0].match, "https://example.com/bar?baz=qux");
  assertEquals(result[0].match_type, "exact");
  assertEquals(result[0].subscriber_id, "XYZ");

  const found = await subscriptions.find();
  assertEquals(found.length, 1);
  assertEquals(
    found[0].subscriptionId,
    "exact/" +
      encodeURIComponent("https://example.com/bar?baz=qux") + "/XYZ",
  );
  assertEquals(found[0].matchType, "exact");
  assertEquals(found[0].startedAt !== null, true);
});

Deno.test("should never refresh started_at when the same key is recorded twice (per-topic DO fan-out)", async () => {
  const { db, d1 } = createDb();
  const subscriptions = new SubscriptionRepo({ db: d1 });

  await subscriptions.start({
    topic: "foo",
    match: "foo",
    matchType: "exact",
    subscriberId: "XYZ",
  });
  db.exec(
    `UPDATE subscription SET started_at = '2000-01-01 00:00:00' WHERE match = 'foo' AND subscriber_id = 'XYZ'`,
  );
  await subscriptions.start({
    topic: "foo",
    match: "foo",
    matchType: "exact",
    subscriberId: "XYZ",
  });

  const result = db.prepare(
    "SELECT topic, started_at FROM subscription WHERE match = ? AND match_type = ? AND subscriber_id = ?",
  ).all("foo", "exact", "XYZ");
  assertEquals(result.length, 1);
  assertEquals(result[0].topic, "foo");
  assertEquals(result[0].started_at, "2000-01-01 00:00:00");
});

Deno.test("should record one fan-out row per canonical topic, sharing one subscription group (mercure id)", async () => {
  const { db, d1 } = createDb();
  const subscriptions = new SubscriptionRepo({ db: d1 });

  await subscriptions.start({
    topic: "foo",
    match: "foo",
    matchType: "exact",
    subscriberId: "XYZ",
  });
  await subscriptions.start({
    topic: "bar",
    match: "foo",
    matchType: "exact",
    subscriberId: "XYZ",
  });

  const rows = db.prepare(
    "SELECT topic FROM subscription WHERE match = ? AND match_type = ? AND subscriber_id = ? ORDER BY topic",
  ).all("foo", "exact", "XYZ");
  assertEquals(rows, [{ topic: "bar" }, { topic: "foo" }]);

  const [first, second] = await subscriptions.find();
  assertEquals(first.subscriptionId, second.subscriptionId);
  assertEquals(first.matchType, "exact");
});

Deno.test("should end active subscriptions, idempotently", async () => {
  const { db, d1 } = createDb();
  const subscriptions = new SubscriptionRepo({ db: d1 });

  await subscriptions.start({
    topic: "foo",
    match: "foo",
    matchType: "exact",
    subscriberId: "XYZ",
  });
  await subscriptions.end({ subscriberId: "XYZ", topic: "foo" });
  await subscriptions.end({ subscriberId: "XYZ", topic: "foo" });

  const result = db.prepare(
    "SELECT count(*) as count FROM subscription",
  ).all();
  assertEquals(result, [{ count: 1 }]);
  assertEquals(await subscriptions.find(), []);
});

Deno.test("should stamp the ended rows of the (subscriber, topic) scope, leaving other topics and subscribers intact", async () => {
  const { d1 } = createDb();
  const subscriptions = new SubscriptionRepo({ db: d1 });

  await subscriptions.start({
    topic: "foo",
    match: "faa",
    matchType: "exact",
    subscriberId: "XYZ",
  });
  await subscriptions.start({
    topic: "foo",
    match: "fee",
    matchType: "exact",
    subscriberId: "XYZ",
  });
  // Same subscription group of the frames above, fanned out to another topic:
  // owned by a different per-topic DO connection, that end() cannot stamp.
  await subscriptions.start({
    topic: "bar",
    match: "faa",
    matchType: "exact",
    subscriberId: "XYZ",
  });
  await subscriptions.start({
    topic: "bar",
    match: "foo",
    matchType: "exact",
    subscriberId: "ZZZ",
  });

  await subscriptions.end({ subscriberId: "XYZ", topic: "foo" });

  const left = await subscriptions.find();
  assertEquals(left.length, 2);
  assertEquals(
    left.map(({ topic, subscriberId }) => `${topic}:${subscriberId}`),
    ["bar:XYZ", "bar:ZZZ"],
  );
});

Deno.test("should filter active subscriptions by match and subscriberId", async () => {
  const { d1 } = createDb();
  const subscriptions = new SubscriptionRepo({ db: d1 });

  await subscriptions.start({
    topic: "foo",
    match: "foo",
    matchType: "exact",
    subscriberId: "XYZ",
  });
  await subscriptions.start({
    topic: "foo",
    match: "bar",
    matchType: "exact",
    subscriberId: "ZZZ",
  });

  const byMatch = await subscriptions.find({ where: { match: "bar" } });
  assertEquals(byMatch.map(({ match }) => match), ["bar"]);

  const bySubscriber = await subscriptions.find({
    where: { subscriber_id: "XYZ" },
  });
  assertEquals(bySubscriber.map(({ match }) => match), ["foo"]);

  const byBoth = await subscriptions.find({
    where: { match: "foo", subscriber_id: "XYZ" },
  });
  assertEquals(byBoth.length, 1);

  const none = await subscriptions.find({
    where: { match: "foo", subscriber_id: "ZZZ" },
  });
  assertEquals(none, []);
});
