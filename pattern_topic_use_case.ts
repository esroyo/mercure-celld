import { TopicRepoLike } from "./types.ts";
import { SubscriberPatternTopic } from "./subscriber.ts";
import { TopicRepo } from "./topic_repo.ts";
import { ORIGINAL_URL_HEADER, scopeRequest } from "./utils.ts";
import { Publisher } from "./publisher.ts";

export class PatternTopicUseCase {
  topicRepo: TopicRepoLike;
  subscribers = new Set<SubscriberPatternTopic>();

  protected _ctx: ConstructorParameters<typeof PatternTopicUseCase>[0];
  protected _env: ConstructorParameters<typeof PatternTopicUseCase>[1];

  constructor(
    ctx: { id: { name: string } },
    env: Pick<Env, "DB" | "SINGLE_TOPIC_USE_CASE">,
  ) {
    this._ctx = ctx;
    this._env = env;
    this.topicRepo = new TopicRepo({ db: this._env.DB });
  }

  async fetch(request: Request) {
    if (request.method === "POST") {
      return this.post(request);
    }
    return this.get(request);
  }

  async get(request: Request) {
    const subscriber = await SubscriberPatternTopic.from(request);
    const isReplaying = subscriber.lastEventId !== null;

    let upstreamResponses: Array<
      { topic: SubscriberPatternTopic["topics"][number]; response: Response }
    >;
    const candidateTopics = isReplaying
      ? (await this.topicRepo.find({
        where: {
          // Only ULID lastEventIds ("#<ulid>") can cut candidates to topics
          // whose newest update is strictly after the resume point
          last_update_id: subscriber.lastEventId !== null &&
              subscriber.lastEventId.startsWith("#")
            ? { gt: subscriber.lastEventId.slice(1) }
            : undefined,
        },
      }))
        .map(({ topic }) => ({ match: topic, matchType: "exact" as const }))
        .filter((candidate) => subscriber.test(candidate.match))
      : [];

    try {
      upstreamResponses = await Promise.all(
        candidateTopics.map(async (topic) => {
          const scopedRequest = scopeRequest(request, topic);
          const id = this._env.SINGLE_TOPIC_USE_CASE.idFromName(topic.match);
          return {
            topic,
            response: await this._env.SINGLE_TOPIC_USE_CASE.get(id).fetch(
              scopedRequest,
            ),
          };
        }),
      );
    } catch (_error) {
      return new Response("Bad Gateway", {
        status: 502,
        statusText: "Bad Gateway",
      });
    }

    const failed = upstreamResponses.find(({ response }) => !response.ok);
    if (failed) {
      return new Response(failed.response.body, {
        status: failed.response.status,
        statusText: failed.response.statusText,
      });
    }

    subscriber.closed.catch(() => {
      this.subscribers.delete(subscriber);
    });

    this.subscribers.add(subscriber);

    for (const { topic, response } of upstreamResponses) {
      if (response.body) {
        subscriber.take(response.body);
        subscriber.connected.add(topic.match);
      }
    }

    return new Response(subscriber.getReadableStream(), {
      headers: {
        "cache-control": "no-cache, no-transform",
        "content-type": "text/event-stream",
        "connection": "keep-alive",
      },
    });
  }

  async post(request: Request) {
    const publisher = await Publisher.from(request);
    if (publisher.topics.length !== 1) {
      return new Response("Bad Request", { status: 400 });
    }
    const topic = publisher.topics[0];
    const results: Array<
      Promise<{
        subscriber: SubscriberPatternTopic;
        response: Response | null;
        error: unknown;
      }>
    > = [];
    for (const subscriber of this.subscribers) {
      if (
        subscriber.connected.has(topic.match) ||
        !subscriber.test(topic.match) ||
        !subscriber.originalRequest
      ) continue;
      // Optimistic marking must stay in the same synchronous block as the
      // guard, or a concurrent publish could double-connect.
      subscriber.connected.add(topic.match);
      results.push((async () => {
        const scopedRequest = scopeRequest(subscriber.originalRequest, topic);
        const id = this._env.SINGLE_TOPIC_USE_CASE.idFromName(topic.match);
        try {
          return {
            subscriber,
            response: await this._env.SINGLE_TOPIC_USE_CASE.get(id).fetch(
              scopedRequest,
            ),
            error: null,
          };
        } catch (error) {
          return { subscriber, response: null, error };
        }
      })());
    }
    const settled = await Promise.all(results);

    // Failed connects abort the subscriber (removed via its `closed`
    // handler) rather than failing the POST: the malfunctioning topic DO
    // fails again at the subsequent single-topic publish phase.
    for (const { subscriber, response, error } of settled) {
      if (response && response.ok && response.body) {
        subscriber.take(response.body);
        continue;
      }
      if (response) {
        void response.body?.cancel().catch(() => {});
      }
      subscriber.abort(
        error ?? new Error(`Connect failed: ${response?.status}`),
      );
    }

    return new Response(null, { status: 204 });
  }
}
