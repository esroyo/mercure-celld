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
