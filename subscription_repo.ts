import type {
  MatchType,
  SubscriptionRecord,
  SubscriptionRepoFilterQuery,
  SubscriptionRepoLike,
} from "./types.ts";
import { buildSubscriptionId } from "./utils.ts";
type PartialDb = Pick<D1Database, "exec" | "prepare">;

type SubscriptionSeed = {
  topic: string;
  match: string;
  matchType: MatchType;
  subscriberId: string;
};

type SubscriptionDbRow = {
  topic: string;
  match: string;
  match_type: MatchType;
  subscriber_id: string;
  started_at: string;
};

export class SubscriptionRepo implements SubscriptionRepoLike {
  protected _db: PartialDb;

  constructor({ db }: { db: PartialDb }) {
    this._db = db;
    this._db.exec(`
        CREATE TABLE IF NOT EXISTS subscription (
          match_type TEXT NOT NULL CHECK (match_type IN ('exact','urlpattern')),
          match TEXT NOT NULL,
          subscriber_id TEXT NOT NULL,
          topic TEXT NOT NULL,
          started_at DATETIME DEFAULT CURRENT_TIMESTAMP,
          ended_at DATETIME,
          PRIMARY KEY (match_type, match, subscriber_id, topic)
        );
        CREATE INDEX IF NOT EXISTS idx_subscription_ended_at
        ON subscription(ended_at);
        CREATE INDEX IF NOT EXISTS idx_subscription_subscriber_topic
        ON subscription(subscriber_id, topic);
    `);
  }

  /**
   * Opens a subscription lifecycle: one row per
   * (match_type, match, subscriber, topic), keyed by the composite primary
   * key. As in upstream Mercure, the subscription entity itself is the
   * (subscriber, matcher) pair — `subscriptionId` — while the row is the
   * per-topic fan-out connection of that group; re-recording the same
   * key within one connection (per-topic DO fan-out) is a no-op, so
   * started_at is the moment the connection first subscribed and is never
   * refreshed. Grouping by (match_type, match) yields the unique
   * subscribers of the future subscription API.
   */
  async start(
    { topic, match, matchType, subscriberId }: SubscriptionSeed,
  ): Promise<void> {
    await this._db.prepare(`
        INSERT INTO subscription (topic, match, match_type, subscriber_id)
        VALUES (?, ?, ?, ?)
        ON CONFLICT DO NOTHING
    `).bind(topic, match, matchType, subscriberId).run();
  }

  /**
   * Terminates the considered subscription lifecycles by stamping the rows,
   * never deleting them. Every still-active subscription of the subscriber
   * connection on the given topic is stamped: subscriber ids are minted per
   * connection and never reused, and each per-topic DO owns the rows of its
   * own fan-out. Error-free to call more than once.
   */
  async end(
    { topic, subscriberId }: { topic: string; subscriberId: string },
  ): Promise<void> {
    await this._db.prepare(`
        UPDATE subscription SET ended_at = CURRENT_TIMESTAMP
        WHERE subscriber_id = ? AND topic = ? AND ended_at IS NULL
    `).bind(subscriberId, topic).run();
  }

  /**
   * Finds active subscriptions (`ended_at IS NULL`), optionally restricted
   * to a given `match` and/or `subscriberId`. Shaped to serve the future
   * Mercure subscription API endpoints.
   */
  async find(
    filter: SubscriptionRepoFilterQuery = {},
  ): Promise<SubscriptionRecord[]> {
    const conditions = ["ended_at IS NULL"];
    const bindings: string[] = [];
    if (filter.where?.match !== undefined) {
      conditions.push("match = ?");
      bindings.push(filter.where.match);
    }
    if (filter.where?.subscriber_id !== undefined) {
      conditions.push("subscriber_id = ?");
      bindings.push(filter.where.subscriber_id);
    }
    const { results } = await this._db.prepare(`
        SELECT topic, match, match_type, subscriber_id, started_at
        FROM subscription
        WHERE ${conditions.join(" AND ")}
        ORDER BY started_at ASC
    `).bind(...bindings).all<SubscriptionDbRow>();
    return results.map((row) => ({
      subscriptionId: buildSubscriptionId({
        matchType: row.match_type,
        match: row.match,
        subscriber: row.subscriber_id,
      }),
      topic: row.topic,
      match: row.match,
      matchType: row.match_type,
      subscriberId: row.subscriber_id,
      startedAt: row.started_at,
    }));
  }
}
