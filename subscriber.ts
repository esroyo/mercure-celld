import { monotonicUlid as _ulid } from "@jsr/std__ulid";
import type {
  Match,
  StreamerLike,
  SubscriberLike,
  SubscriberStreamerLike,
} from "./types.ts";
import { compileMatcher, matchesTopic, parseGetRequest } from "./utils.ts";
import { SseStreamer } from "./sse_streamer.ts";

export class Subscriber implements SubscriberStreamerLike {
  id: string;
  lastEventId: string;
  topics: Match[];
  originalRequest: Request | null;
  /**
   * The faithful original matchers of the subscribe request, recovered from
   * the `x-mercure-original-url` header when present; null when the request
   * was not stamped (direct/cold DO access, tests).
   */
  originalTopics: Match[] | null;
  connected: Set<Match["match"]> = new Set();

  protected _channel: StreamerLike = new SseStreamer();

  constructor(
    { id, lastEventId, topics, originalRequest, originalTopics }:
      & Partial<
        Pick<
          SubscriberLike,
          "id" | "lastEventId" | "originalRequest" | "originalTopics"
        >
      >
      & Required<Pick<SubscriberLike, "topics">> = { topics: [] },
    { ulid = _ulid }: { ulid?: () => string } = {},
  ) {
    this.id = id || ulid();
    this.lastEventId = lastEventId ?? null;
    this.topics = topics ?? [];
    this.originalRequest = originalRequest ?? null;
    this.originalTopics = originalTopics ?? null;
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
    const { lastEventId, topics, originalTopics, subscriberId } =
      parseGetRequest(request);
    return new this({
      id: subscriberId ?? undefined,
      lastEventId: lastEventId === "earliest" ? "" : lastEventId,
      topics,
      originalRequest: request,
      originalTopics,
    });
  }
}

export class SubscriberSingleTopic extends Subscriber {
  constructor(...args) {
    super(...args);
    const exact = new Set(
      this.topics.filter((t) => t.matchType === "exact").map((t) => t.match),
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
      this.topics.filter((t) => t.matchType === "exact").map((t) => t.match),
    );
    if (exact.size !== this.topics.length || this.topics.length < 2) {
      throw new Error("SubscriberMultiTopic requires 2 or more exact topics");
    }
  }
}

export class SubscriberPatternTopic extends Subscriber {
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
    // Reject un-compilable patterns at construction (subscribe time),
    // mirroring upstream's fail-fast: pre-warm the lazy compile.
    for (const t of this.topics) {
      if (compileMatcher(t) === null) {
        throw new TypeError("Invalid urlpattern topic matcher");
      }
    }
  }

  /**
   * Tests whether the given topic matches any of the subscriber's
   * urlpattern matchers. Patterns are compiled once at construction and
   * memoized on the matcher value (see compileMatcher).
   */
  test(topic: string): boolean {
    return this.topics.some((t) => matchesTopic(t, topic));
  }
}
