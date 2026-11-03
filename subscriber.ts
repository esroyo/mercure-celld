import { monotonicUlid as _ulid } from "@jsr/std__ulid";
import type {
  Match,
  StreamerLike,
  SubscriberLike,
  SubscriberStreamerLike,
} from "./types.ts";
import { parseGetRequest } from "./utils.ts";
import { SseStreamer } from "./sse_streamer.ts";

export class Subscriber implements SubscriberStreamerLike {
  id: string;
  lastEventId: string;
  topics: Match[];
  connected: Set<Match> = new Set();

  protected _channel: StreamerLike = new SseStreamer();

  constructor(
    { id, lastEventId, topics }:
      & Partial<Pick<SubscriberLike, "id" | "lastEventId">>
      & Required<Pick<SubscriberLike, "topics">> = { topics: [] },
    { ulid = _ulid }: { ulid?: () => string } = {},
  ) {
    this.id = id || ulid();
    this.lastEventId = lastEventId ?? null;
    this.topics = topics ?? [];
  }

  get topic() {
    return this.topics[0]?.match;
  }

  async isAuthorized(options: { topic: string }) {
    // TODO
    return false;
  }

  get abort() {
    return this._channel.abort.bind(this._channel);
  }

  get close() {
    return this._channel.close.bind(this._channel);
  }

  get closed() {
    return this._channel.closed;
  }

  get getReadableStream() {
    return this._channel.getReadableStream.bind(this._channel);
  }

  get emit() {
    return this._channel.emit.bind(this._channel);
  }

  get take() {
    return this._channel.take.bind(this._channel);
  }

  static async from<T>(
    this: new (...args: any[]) => T,
    request: Request,
  ): Promise<T> {
    const { lastEventId, topics } = parseGetRequest(request);
    return new this({
      lastEventId: lastEventId === "earliest" ? "" : lastEventId,
      topics,
    });
  }
}

export class SubscriberSingleTopic extends Subscriber {
  constructor(...args) {
    super(...args);
    const exact = new Set(
      this.topics.filter((t) => t.matchType !== "urlpattern").map((t) =>
        t.match
      ),
    );
    if (exact.size !== this.topics.length || this.topics.length !== 1) {
      throw new Error("SubscriberSingleTopic requires 1 exact topic");
    }
  }
}

export class SubscriberMultiTopic extends Subscriber {
  constructor(...args) {
    super(...args);
    const exact = new Set(
      this.topics.filter((t) => t.matchType !== "urlpattern").map((t) =>
        t.match
      ),
    );
    if (exact.size !== this.topics.length || this.topics.length < 2) {
      throw new Error("SubscriberMultiTopic requires 2 or more exact topics");
    }
  }
}

/**
 * Synthetic hub URL used as the base for evaluating relative URLPattern
 * matchers and relative topics. The hub URL is not configurable yet; swap
 * this constant for the configured hub URL when it lands.
 */
const HUB_BASE_URL = new URL("http://localhost/.well-known/mercure");

export class SubscriberPatternTopic extends Subscriber {
  protected _patterns: URLPattern[];

  constructor(...args) {
    super(...args);
    const pattern = new Set(
      this.topics.filter((t) => t.matchType === "urlpattern").map((t) =>
        t.match
      ),
    );
    if (pattern.size !== this.topics.length || this.topics.length === 0) {
      throw new Error(
        "SubscriberPatternTopic requires 1 or more urlpattern topics",
      );
    }
    this._patterns = this.topics.map((t) =>
      new URLPattern(t.match, HUB_BASE_URL.href)
    );
  }

  /**
   * Tests whether the given topic matches any of the subscriber's
   * urlpattern patterns. Patterns and topics are evaluated per the
   * URL Pattern Living Standard: a topic matches only if the pattern
   * accepts the topic string as a URL (+HUB_BASE_URL as the base for
   * relative references). A topic that cannot be parsed as a URL
   * reference against the hub URL never matches.
   */
  test(topic: string): boolean {
    try {
      return this._patterns.some((pattern) =>
        pattern.test(topic, HUB_BASE_URL.href)
      );
    } catch {
      return false;
    }
  }
}
