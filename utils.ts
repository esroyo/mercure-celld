import { monotonicUlid } from "@jsr/std__ulid";
import { Match, MatchType, SseUpdatePost } from "./types.ts";

/**
 * Hub-assigned per-connection subscriber identity. Generated once per SSE
 * connection by the entrypoint worker and propagated to every per-topic
 * Durable Object via the forwarded request headers, so subscription records
 * are keyed consistently (the "subscriber" identifier of the Mercure
 * subscription API).
 */
export const SUBSCRIBER_ID_HEADER = "x-mercure-subscriber-id";

/**
 * The verbatim URL of the original subscribe request. Downstream use cases
 * rewrite search params (e.g. replace matchers with concrete topics), so
 * the faithful original matchers are only recoverable from this.
 */
export const ORIGINAL_URL_HEADER = "x-mercure-original-url";

/**
 * Builds the Mercure-style subscription id:
 * percent-encoded "{match_type}/{match}/{subscriber}".
 */
export function buildSubscriptionId(
  { matchType, match, subscriber }: {
    matchType: MatchType;
    match: string;
    subscriber: string;
  },
): string {
  return `${encodeURIComponent(matchType)}/${encodeURIComponent(match)}/${
    encodeURIComponent(subscriber)
  }`;
}

const params: Record<string, MatchType> = {
  "topic": "exact",
  "match": "exact",
  "match_exact": "exact",
  "topic[]": "exact",
  "match[]": "exact",
  "match_exact[]": "exact",
  "match_urlpattern": "urlpattern",
  "match_urlpattern[]": "urlpattern",
};

export type ParsedGetRequest = {
  lastEventId: string | "earliest" | null;
  /**
   * The matchers of the inspected request. Downstream (per-topic DOs)
   * receive a rewritten URL, where these matchers are the concrete topics
   * that request was fanned out to.
   */
  topics: Match[];
  /**
   * The faithful original matchers, recovered from the
   * `x-mercure-original-url` header when present (single-DO or served
   * directly): null when absent.
   */
  originalTopics: Match[] | null;
  /**
   * The hub-assigned per-connection subscriber id from the
   * `x-mercure-subscriber-id` header. Null when absent.
   */
  subscriberId: string | null;
};

function parseTopics(searchParams: URLSearchParams): Match[] {
  const topics: Match[] = [];
  for (const [key, value] of searchParams.entries()) {
    if (topics.find((t) => t.match === value)) continue;
    const matchType = params[key];
    if (matchType) {
      topics.push({ match: value, matchType });
    }
  }
  return topics;
}

export function parseGetRequest(request: Request): ParsedGetRequest {
  const url = new URL(request.url);
  const lastEventId = url.searchParams.get("last_event_id") ??
    url.searchParams.get("lastEventId") ??
    url.searchParams.get("lastEventID") ??
    request.headers.get("last-event-id");
  let originalTopics: Match[] | null = null;
  const originalUrl = request.headers.get(ORIGINAL_URL_HEADER);
  if (originalUrl !== null) {
    const originalMatch = parseTopics(new URL(originalUrl).searchParams);
    if (originalMatch.length) originalTopics = originalMatch;
  }
  return {
    lastEventId,
    topics: parseTopics(url.searchParams),
    originalTopics,
    subscriberId: request.headers.get(SUBSCRIBER_ID_HEADER),
  };
}

export async function parsePostRequest(
  request: Request,
): Promise<SseUpdatePost | null> {
  const contentType = request.headers.get("content-type")?.split(";")[0].trim();
  if (contentType !== "application/x-www-form-urlencoded") return null;
  const formData = await request.formData();
  return {
    id: formData.get("id"),
    data: formData.get("data") ?? undefined,
    private: formData.get("private"),
    retry: formData.get("retry"),
    topics: formData.getAll("topic").map((t) => ({
      match: t as string,
      matchType: "exact",
    })),
    type: formData.get("type"),
  } as SseUpdatePost;
}

/**
 * Synthetic hub URL used as the base for evaluating relative URLPattern
 * matchers and relative topics. The hub URL is not configurable yet; swap
 * this constant for the configured hub URL when it lands.
 */
const HUB_BASE_URL = new URL("http://localhost/.well-known/mercure");

export function matchesTopic(matcher: Match, topic: string): boolean {
  const { match, matchType } = matcher;
  if (matchType !== "urlpattern") return match === topic;
  const pattern = compileMatcher(matcher);
  if (pattern === null) return false;
  try {
    return pattern.test(topic, HUB_BASE_URL.href);
  } catch {
    return false;
  }
}

/**
 * Compiles a urlpattern matcher's pattern against the hub base, memoizing
 * the compiled URLPattern on the matcher value: once per connection, so
 * the compile cost is paid once. Returns null for patterns that cannot
 * compile — callers decide the failure semantics.
 */
export function compileMatcher(matcher: Match): URLPattern | null {
  if (matcher.pattern === undefined) {
    try {
      matcher.pattern = new URLPattern(matcher.match, HUB_BASE_URL.href);
    } catch {
      matcher.pattern = null;
    }
  }
  return matcher.pattern;
}

/**
 * Stamps a GET (SSE subscribe) request with the per-connection subscriber
 * id and the untouched original URL. Both headers are hub-controlled: any
 * inbound values are stripped first, so a client can never spoof an
 * identity or inject original matchers through them.
 */
export function stampConnectionHeaders(request: Request): Request {
  const headers = new Headers(request.headers);
  headers.delete(SUBSCRIBER_ID_HEADER);
  headers.delete(ORIGINAL_URL_HEADER);
  headers.set(SUBSCRIBER_ID_HEADER, monotonicUlid());
  headers.set(ORIGINAL_URL_HEADER, request.url);
  return new Request(request, { headers });
}

export function scopeRequest(
  request: Request,
  topic: { match: string; matchType: "exact" },
): Request {
  const singleTopicUrl = new URL(request.url);
  for (const param of Object.keys(params)) {
    singleTopicUrl.searchParams.delete(param);
  }
  singleTopicUrl.searchParams.set("match", topic.match);
  return new Request(singleTopicUrl, {
    headers: request.headers,
    method: request.method,
    signal: request.signal,
  });
}
