import { TopicRepoLike } from "./types.ts";
import { SubscriberPatternTopic } from "./subscriber.ts";
import { TopicRepo } from "./topic_repo.ts";
import { scopeRequest } from "./utils.ts";

export class PatternTopicUseCase {
  topicRepo: TopicRepoLike;
  subscribers = new Set<SubscriberPatternTopic>();

  protected _ctx: ConstructorParameters<typeof PatternTopicUseCase>[0];
  protected _env: ConstructorParameters<typeof PatternTopicUseCase>[1];

  constructor(
    ctx: Pick<DurableObjectState, "id">,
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
        subscriber.connected.add(topic);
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
    /*
    const publisher = await Publisher.from(request);
    for (const pubTopic of publisher.topics) {
      for (const subscriber of this.subscribers) {
        for (const subTopic of subscriber.topics) {
          if (subTopic.test(pubTopic)) {
            subscriber.connect(topic, xxx);
          }
        }
      }
    }
  */
    return new Response(null, { status: 204 });
  }
}
