import {
  parseGetRequest,
  parsePostRequest,
  stampConnectionHeaders,
} from "./utils.ts";
export { ORIGINAL_URL_HEADER, SUBSCRIBER_ID_HEADER } from "./utils.ts";
export { SingleTopicUseCase } from "./single_topic_use_case.ts";
export { MultiTopicUseCase } from "./multi_topic_use_case.ts";
export { PatternTopicUseCase } from "./pattern_topic_use_case.ts";

export default {
  async fetch(request: Request, env: Env) {
    if (request.method === "GET") {
      request = stampConnectionHeaders(request);
      const { topics } = parseGetRequest(request);
      if (!topics.length) {
        return new Response("Not Found", { status: 404 });
      } else if (
        topics.length === 1 && topics.every((t) => t.matchType === "exact")
      ) {
        const id = env.SINGLE_TOPIC_USE_CASE.idFromName(topics[0].match);
        return env.SINGLE_TOPIC_USE_CASE.get(id).fetch(request);
      } else if (topics.every((t) => t.matchType === "exact")) {
        const location = request.cf?.country || "global";
        const id = env.MULTI_TOPIC_USE_CASE.idFromName(
          `multi-topic-${location}`,
        );
        return env.MULTI_TOPIC_USE_CASE.get(id).fetch(request);
      } else {
        const id = env.PATTERN_TOPIC_USE_CASE.idFromName("pattern-topic");
        return env.PATTERN_TOPIC_USE_CASE.get(id).fetch(request);
      }
    }
    if (request.method === "POST") {
      const content = await parsePostRequest(request);
      const responses = await Promise.all(content.topics.map(async ({ match }) => {
        const id = env.SINGLE_TOPIC_USE_CASE.idFromName(match);
        const clone = new URLSearchParams(
          content.data.map((value) => ["data", value]),
        );
        clone.append("topic", match);
        for (const key of ["id", "private", "retry", "type"]) {
          const value = content[key];
          if (value) clone.append(key, value);
        }
        return await env.SINGLE_TOPIC_USE_CASE.get(id).fetch(
          new Request(request.url, {
            body: clone,
            headers: request.headers,
            method: request.method,
            signal: request.signal,
          }),
        );
      }));
      const failed = responses.find((response) => !response.ok);
      if (failed) {
        return new Response(failed.response.body, {
          status: failed.response.status,
          statusText: failed.response.statusText,
        });
      }
      return new Response(null, { status: 200 });
    }
  },
};
