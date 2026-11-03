import type { ActivityLike } from "./types.ts";

type PartialDb = Pick<D1Database, "exec" | "prepare">;

type ActivityOptions = { recentWindowMs?: number };

const DEFAULT_WINDOW_MS = 15 * 60 * 1000;

/**
 * Formats a Date as a UTC "YYYY-MM-DD HH:MM:SS" string, matching the
 * representation SQLite's CURRENT_TIMESTAMP produces.
 */
function toSqliteTimestamp(at: Date): string {
  return at.toISOString().replace("T", " ").slice(0, 19);
}

export class Activity implements ActivityLike {
  protected _db: ConstructorParameters<typeof Activity>[1]["db"];
  protected _recentWindowMs: number;

  constructor(
    { recentWindowMs = DEFAULT_WINDOW_MS }: ActivityOptions = {},
    { db }: { db: PartialDb },
  ) {
    this._db = db;
    this._db.exec(`
        CREATE TABLE IF NOT EXISTS topic_activity (
          topic_name TEXT PRIMARY KEY,
          created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
          updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
        );
        CREATE INDEX IF NOT EXISTS idx_topic_activity_updated_at
        ON topic_activity(updated_at DESC);
    `);
    this._recentWindowMs = recentWindowMs;
  }

  async update({ topic }: { topic: string }) {
    this._db.prepare(`
        INSERT INTO topic_activity (topic_name) 
        VALUES (?)
        ON CONFLICT(topic_name) DO UPDATE SET 
        updated_at = CURRENT_TIMESTAMP
    `).bind(topic).run();
  }

  /**
   * Finds recently active topics. When no filter is given, the cutoff is
   * `now - recentWindowMs` (constructor option, default 15 minutes).
   * `filter.where.updated_at.gte` is a UTC "YYYY-MM-DD HH:MM:SS" string,
   * compared lexically against CURRENT_TIMESTAMP values.
   */
  async findTopics(
    filter: { where?: { updated_at: { gte: string } } } = {},
  ): Promise<{ topic: string }[]> {
    const cutoff = filter.where?.updated_at?.gte ??
      toSqliteTimestamp(new Date(Date.now() - this._recentWindowMs));
    const { results } = await this._db.prepare(`
        SELECT topic_name as topic
        FROM topic_activity
        WHERE updated_at >= ?
        ORDER BY created_at ASC
    `).bind(cutoff).all<{ topic: string }>();
    return results;
  }
}
