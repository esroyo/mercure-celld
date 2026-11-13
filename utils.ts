import { Match, MatchType, SseUpdatePost } from "./types.ts";

const matchExactKeys = [
  "topic",
  "match",
  "match_exact",
  "topic[]",
  "match[]",
  "match_exact[]",
];
const matchUrlPatternKeys = [
  "match_urlpattern",
  "match_urlpattern[]",
];

export function parseGetRequest(
  request: Request,
): { lastEventId: string | "earliest" | null; topics: Match[] } {
  const url = new URL(request.url);
  const lastEventId = url.searchParams.get("last_event_id") ??
    url.searchParams.get("lastEventId") ??
    url.searchParams.get("lastEventID") ??
    request.headers.get("last-event-id");
  const topics: Match[] = [];
  for (const [key, value] of url.searchParams.entries()) {
    if (topics.find((t) => t.match === value)) continue;
    if (matchExactKeys.includes(key)) {
      topics.push({ match: value, matchType: "exact" });
    } else if (matchUrlPatternKeys.includes(key)) {
      topics.push({ match: value, matchType: "urlpattern" });
    }
  }
  return {
    lastEventId,
    topics,
  };
}

export async function parsePostRequest(
  request: Request,
): Promise<SseUpdatePost | null> {
  if (
    request.headers.get("content-type") !== "application/x-www-form-urlencoded"
  ) return null;
  const formData = await request.formData();
  return {
    id: formData.get("id"),
    data: formData.getAll("data"),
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
