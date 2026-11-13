import type { TopicRepoFilterQuery, TopicRepoLike } from "./types.ts";

type PartialDb = Pick<D1Database, "exec" | "prepare">;

export class TopicRepo implements TopicRepoLike {
  protected _db: PartialDb;

  constructor({ db }: { db: PartialDb }) {
    this._db = db;
    this._db.exec(`
        CREATE TABLE IF NOT EXISTS topic_meta (
          topic TEXT PRIMARY KEY,
          first_update_id TEXT,
          last_update_id TEXT,
          publication_count INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_topic_meta_last_update_id
        ON topic_meta(last_update_id DESC);
    `);
  }

  /**
   * Records a publication: upserts the topic's ledger row (one per topic),
   * refreshing last_update_id and incrementing the publication count. The
   * first publication seeds first_update_id, which then never moves until
   * an update is released.
   */
  async record(
    { topic, updateId }: { topic: string; updateId: string },
  ): Promise<void> {
    await this._db.prepare(`
        INSERT INTO topic_meta (topic, first_update_id, last_update_id, publication_count)
        VALUES (?, ?, ?, 1)
        ON CONFLICT(topic) DO UPDATE SET
        first_update_id = COALESCE(topic_meta.first_update_id, excluded.first_update_id),
        last_update_id = excluded.last_update_id,
        publication_count = publication_count + 1
    `).bind(topic, updateId, updateId).run();
  }

  /**
   * Releases count publications from the ledger (see topic_meta) after the
   * topic's DO evicted them from the head of its own history. Releasing
   * down to an empty history (firstUpdateId null) makes the topic inactive:
   * find() never matches it until a new publication. The retained window
   * [first_update_id, last_update_id] stays consistent: the new head also
   * clamps last_update_id up from below.
   */
  async release(
    { topic, count, firstUpdateId }: {
      topic: string;
      count: number;
      firstUpdateId: string | null;
    },
  ): Promise<void> {
    if (firstUpdateId === null) {
      await this._db.prepare(`
          UPDATE topic_meta SET
          publication_count = 0,
          first_update_id = NULL,
          last_update_id = NULL
          WHERE topic = ?
      `).bind(topic).run();
      return;
    }
    await this._db.prepare(`
        UPDATE topic_meta SET
        publication_count = MAX(publication_count - ?, 1),
        first_update_id = ?,
        last_update_id = MAX(last_update_id, ?)
        WHERE topic = ?
    `).bind(count, firstUpdateId, firstUpdateId, topic).run();
  }

  /**
   * Finds topics with retained publications (`publication_count > 0`).
   * Released (empty) topics never match. `filter.where.last_update_id` cuts
   * the set by update id: ULID ordering is chronological, so `gt` keeps
   * only topics whose newest update is strictly after the given resume
   * point, and `gte` keeps those at or after it.
   */
  async find(
    filter: TopicRepoFilterQuery = {},
  ): Promise<{ topic: string; firstUpdateId: string | null }[]> {
    const conditions = ["publication_count > 0"];
    const bindings: string[] = [];
    const lastUpdateId = filter.where?.last_update_id;
    if (lastUpdateId?.gt !== undefined) {
      conditions.push("last_update_id > ?");
      bindings.push(lastUpdateId.gt);
    }
    if (lastUpdateId?.gte !== undefined) {
      conditions.push("last_update_id >= ?");
      bindings.push(lastUpdateId.gte);
    }
    const { results } = await this._db.prepare(`
        SELECT topic, first_update_id as firstUpdateId
        FROM topic_meta
        WHERE ${conditions.join(" AND ")}
        ORDER BY last_update_id ASC
    `).bind(...bindings).all<{ topic: string; firstUpdateId: string | null }>();
    return results;
  }
}
