import { TopicRepoLike } from "./types.ts";
import { Publisher } from "./publisher.ts";
import { SubscriberPatternTopic } from "./subscriber.ts";
import { TopicRepo } from "./topic_repo.ts";

const params = [
  "topic",
  "match",
  "match_exact",
  "topic[]",
  "match[]",
  "match_exact[]",
  "match_urlpattern",
  "match_urlpattern[]",
];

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
        .map(({ topic }) => ({ match: topic, matchType: "exact" }))
        .filter((candidate) => subscriber.test(candidate.match))
      : [];

    try {
      upstreamResponses = await Promise.all(
        candidateTopics.map(async (topic) => {
          const singleTopicUrl = new URL(request.url);
          for (const param of params) singleTopicUrl.searchParams.delete(param);
          singleTopicUrl.searchParams.set("match", topic.match);
          const id = this._env.SINGLE_TOPIC_USE_CASE.idFromName(topic.match);
          return {
            topic,
            response: await this._env.SINGLE_TOPIC_USE_CASE.get(id).fetch(
              new Request(singleTopicUrl, {
                headers: request.headers,
                method: request.method,
                signal: request.signal,
              }),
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
