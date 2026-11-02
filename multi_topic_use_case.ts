import { SubscriberMultiTopic } from "./subscriber.ts";

export class MultiTopicUseCase {
  subscribers: Set<SubscriberMultiTopic> = new Set();

  protected _ctx: ConstructorParameters<typeof MultiTopicUseCase>[0];
  protected _env: ConstructorParameters<typeof MultiTopicUseCase>[1];

  constructor(
    ctx: Partial<Pick<DurableObjectState, "id">>,
    env: Pick<Env, "SINGLE_TOPIC_USE_CASE">,
  ) {
    this._ctx = ctx;
    this._env = env;
  }

  async fetch(request: Request) {
    return this.get(request);
  }

  async get(request: Request) {
    const subscriber = await SubscriberMultiTopic.from(request);

    let upstreamResponses: Array<
      { topic: SubscriberMultiTopic["topics"][number]; response: Response }
    >;
    const candidateTopics = subscriber.topics;
    try {
      upstreamResponses = await Promise.all(
        candidateTopics.map(async (topic) => {
          const singleTopicUrl = new URL(request.url);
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
}
