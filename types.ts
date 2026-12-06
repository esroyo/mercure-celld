export type SseUpdatePost = {
  /**
   * Identifier of the updated topic. MAY appear more than once: the
   * first occurrence is the canonical topic, any others are
   * alternate topics.
   */
  topics: { match: string; matchType: "exact" }[];

  /**
   * Payload of the update. Anything you want: JSON, HTML, JSON Patch, plain text.
   * A single value; embedded line breaks are serialized as several SSE `data:` fields.
   */
  data?: string;

  /**
   * If present, the update is private. The hub delivers it only to
   * subscribers authorized for the topic.
   *
   * Without the private field, an update is public: the hub sends
   * it to every subscriber whose matchers hit, regardless of whether
   * they presented a token.
   *
   * With private=on (the value can be anything; on is the convention),
   * the update is private: a subscriber receives it only if its token
   * grants subscribe on at least one of the update's topics.
   */
  private?: string;

  /**
   * Custom event ID. Must not start with # or equal the reserved value
   * earliest. The hub assigns one if you don't.
   */
  id?: string;

  /**
   * Custom SSE event type. Defaults to message. mercure is reserved for
   * hub-generated events and is rejected with a 400.
   */
  type?: string;

  /**
   * Reconnection time hint, in milliseconds.
   */
  retry?: string;
};

export interface SseUpdateLike {
  /**
   * The message payload split into its SSE `data:` lines (CR, LF and
   * CRLF normalize to LF). One element per `data:` field: when the
   * EventSource receives consecutive `data:` lines it concatenates
   * them with a newline between each one, dropping the trailing one.
   */
  eventData: string[];

  /**
   * The event ID to set the EventSource object's last event ID value.
   */
  eventId: string;

  /**
   * A string identifying the type of event described.
   * If this is specified, an event will be dispatched on the
   * browser to the listener for the specified event name; the
   * website source code should use addEventListener() to listen
   * for named events. The onmessage handler is called if no event
   * name is specified for a message.
   */
  eventType: string | null;

  /**
   * The reconnection time. If the connection to the server is lost,
   * the browser will wait for the specified time before attempting
   * to reconnect. This must be an integer, specifying the
   * reconnection time in milliseconds. If a non-integer value is
   * specified, the field is ignored.
   */
  eventRetry: number | null;

  /**
   * The internal ULID.
   */
  id: string;

  /**
   * The public ID of the updated Topic. MAY appear more than once: the
   * first occurrence is the canonical topic, any others are
   * alternate topics.
   */
  topic: string;

  /**
   * If present, the message is private. The hub delivers it only to subscribers authorized for the topic.
   */
  private: 0 | 1;
}

export type SseUpdateRow = {
  event_id: string | null;
  event_data: string | null;
  event_type: string | null;
  event_retry: number | null;
  id: string;
  private: 0 | 1;
};

/**
 * Represents a client for a specific topic.
 */
export interface ClientLike {
  /**
   * The internal ULID for this client.
   */
  id: string;

  /**
   * The public ID of the target Topic.
   */
  topic: string;
  topics: Match[];

  isAuthorized(options: { topic: string }): Promise<boolean>;
}

/**
 * Represents a subscriber's state and details for a specific topic.
 */
export interface SubscriberLike extends ClientLike {
  /**
   * The event ID of the last update received by the subscriber.
   *
   * Used on reconnection as the marker to resume pending messages.
   *
   * - `""` (empty string): Receive all messages since the start of the topic.
   * - `null`: Receive all messages published from the exact moment the subscription was created.
   */
  lastEventId: string | null;

  originalRequest?: Request | null;

  /**
   * The faithful original matchers of the subscribe request, recovered from
   * the `x-mercure-original-url` header when present, used for per-subscription
   * recording. Null when the request was not stamped (direct/cold DO
   * access, tests).
   */
  originalTopics?: Match[] | null;
}

export interface SubscriberStreamerLike extends SubscriberLike, StreamerLike {}

/**
 * Represents a publisher's state and details for a specific topic.
 */
export interface PublisherLike extends ClientLike {
  content: SseUpdatePost;
}

type SseUpdateFilterQuery = {
  where?: { id: { gt: string } } | { event_id: string };
};

/**
 * Represents a topic state.
 */
export interface TopicLike {
  /**
   * The public ID of the Topic.
   */
  name: string;
  addSseUpdate(update: SseUpdateLike): Promise<void>;
  findSseUpdate(filter?: SseUpdateFilterQuery): Promise<SseUpdateLike[]>;
}

export type TopicRepoFilterQuery = {
  /**
   * `gt`/`gte` are ULIDs, compared lexically against stored first/last
   * update ids.
   */
  where?: { last_update_id: { gt?: string; gte?: string } };
};

/**
 * A subscription record, as shaped for the future Mercure subscription API.
 */
export type SubscriptionRecord = {
  /**
   * The percent-encoded Mercure subscription id:
   * "{match_type}/{match}/{subscriber}". Derived from the other fields.
   */
  subscriptionId: string;

  /**
   * The canonical topic of the recording Durable Object.
   */
  topic: string;

  /**
   * The matcher the subscriber registered.
   */
  match: string;
  matchType: MatchType;

  /**
   * The hub-assigned identifier of the subscriber connection.
   */
  subscriberId: string;

  /**
   * UTC "YYYY-MM-DD HH:MM:SS" timestamp of the subscription's birth.
   */
  startedAt: string;
};

/**
 * Represents the hub-wide publication ledger of per-topic Durable Objects,
 * centralized in the D1 database (one topic_meta row per topic).
 */
export interface TopicRepoLike {
  /**
   * Records a publication: upserts the topic's ledger row (one per topic),
   * refreshing `last_update_id` and incrementing the publication count.
   * `updateId` is the hub-assigned ULID of the update.
   */
  record(options: { topic: string; updateId: string }): Promise<void>;

  /**
   * Releases `count` publications from the topic's ledger row after its
   * Durable Object evicted them from the head of its history. When the
   * topic's history is empty afterwards (`firstUpdateId` null), the topic
   * no longer counts as active. The retained window
   * [first_update_id, last_update_id] stays consistent: the new head also
   * clamps `last_update_id` up from below.
   */
  release(options: {
    topic: string;
    count: number;
    firstUpdateId: string | null;
  }): Promise<void>;

  /**
   * Finds topics with retained publications (`publication_count > 0`).
   * Released (empty) topics never match. `filter.where.last_update_id` cuts
   * the set by update id: ULID ordering is chronological, so `gt` keeps
   * only topics whose newest update is strictly after the given resume
   * point, and `gte` keeps those at or after it.
   */
  find(
    filter?: TopicRepoFilterQuery,
  ): Promise<{ topic: string; firstUpdateId: string | null }[]>;
}

export type SubscriptionRepoFilterQuery = {
  where?: { match?: string; subscriber_id?: string };
};

/**
 * Represents the hub-wide subscription registry, centralized in the D1
 * database (one subscription row per (match_type, match, subscriber, topic)).
 * As in upstream Mercure the subscription entity itself is the
 * (subscriber, matcher) pair — the rows are its per-topic fan-out
 * connections, so grouping by (match_type, match) counts unique subscribers
 * for the subscription API.
 */
export interface SubscriptionRepoLike {
  /**
   * Opens a subscription lifecycle for the given
   * (match, matchType, subscriber) key on the concrete `topic`. Recording
   * the same (topic-adjusted) key twice within one connection
   * (per-topic DO fan-out) is a no-op, so `started_at` is never refreshed.
   */
  start(options: {
    topic: string;
    match: string;
    matchType: MatchType;
    subscriberId: string;
  }): Promise<void>;

  /**
   * Terminates the (subscriberId, topic)-scoped subscription lifecycles by
   * stamping `ended_at` on the rows, never deleting them. Every
   * still-active subscription of the subscriber connection on the topic is
   * stamped: subscriber ids are minted per connection and never reused, and
   * each per-topic DO owns the rows of its own fan-out. Error-free to call
   * more than once.
   */
  end(options: { subscriberId: string; topic: string }): Promise<void>;

  /**
   * Finds active subscriptions (`ended_at` null), optionally restricted to
   * a given `match` and/or `subscriber_id`.
   */
  find(filter?: SubscriptionRepoFilterQuery): Promise<SubscriptionRecord[]>;
}

export type MatchType = "exact" | "urlpattern";
export type Match = {
  match: string;
  /**
   * How `match` is interpreted: exact string comparison, or a
   * URLPattern. Always present: the parser never emits a bare
   * `{ match }` matcher.
   */
  matchType: MatchType;
  /**
   * Lazily compiled URLPattern for urlpattern matchers, memoized on the
   * value at first compile against the hub base (see compileMatcher in
   * utils.ts): once per connection, so the compile cost is paid once.
   * Null for patterns that cannot compile: SubscriberPatternTopic
   * rejects them at construction, and elsewhere a broken pattern never
   * matches instead of failing the connection. Never set for exact
   * matchers.
   */
  pattern?: URLPattern | null;
};

export interface StreamerLike {
  abort(reason?: unknown): Promise<void>;
  close: () => Promise<void>;
  closed: Promise<void>;
  getReadableStream(
    options?: { preventCancel?: boolean },
  ): ReadableStream<Uint8Array>;
  take(
    upstream: ReadableStream,
    options?: { preventClose?: boolean },
  ): Promise<void>;
  emit(text: string): Promise<void>;
}
