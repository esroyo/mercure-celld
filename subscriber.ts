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
      new URLPattern({ pathname: t.match })
    );
  }

  /**
   * Tests whether the given topic name matches any of the subscriber's
   * urlpattern patterns. Patterns and topics are compared verbatim
   * (leading-slash shapes must agree), with no URL normalization.
   */
  test(topic: string): boolean {
    return this._patterns.some((pattern) => pattern.test({ pathname: topic }));
  }
}
