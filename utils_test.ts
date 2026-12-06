import { assertEquals, assertNotEquals } from "@std/assert";
import {
  ORIGINAL_URL_HEADER,
  parseGetRequest,
  parsePostRequest,
  scopeRequest,
  stampConnectionHeaders,
  SUBSCRIBER_ID_HEADER,
} from "./utils.ts";

Deno.test("[parseGetRequest] should default the topics value to empty array", async (_t) => {
  const request = new Request("http://localhost/");
  assertEquals(parseGetRequest(request).topics, []);
});

Deno.test("[parseGetRequest] should take the topics value from topic param", async (_t) => {
  const request = new Request("http://localhost/?topic=a");
  assertEquals(parseGetRequest(request).topics, [{
    match: "a",
    matchType: "exact",
  }]);
});

Deno.test("[parseGetRequest] should take the topics value from topic params", async (_t) => {
  const request = new Request("http://localhost/?topic=a&topic=b");
  assertEquals(parseGetRequest(request).topics, [{
    match: "a",
    matchType: "exact",
  }, { match: "b", matchType: "exact" }]);
});

Deno.test("[parseGetRequest] should dedupe the topics keeping order", async (_t) => {
  const request = new Request("http://localhost/?topic=a&topic=b&topic=a");
  assertEquals(parseGetRequest(request).topics, [{
    match: "a",
    matchType: "exact",
  }, { match: "b", matchType: "exact" }]);
});

Deno.test("[parseGetRequest] should take the topics value from topic array-param", async (_t) => {
  const request = new Request("http://localhost/?topic[]=a&topic[]=b");
  assertEquals(parseGetRequest(request).topics, [{
    match: "a",
    matchType: "exact",
  }, { match: "b", matchType: "exact" }]);
});

Deno.test("[parseGetRequest] should take the topics value from match param", async (_t) => {
  const request = new Request("http://localhost/?match=a");
  assertEquals(parseGetRequest(request).topics, [{
    match: "a",
    matchType: "exact",
  }]);
});

Deno.test("[parseGetRequest] should take the topics value from match params", async (_t) => {
  const request = new Request("http://localhost/?match=a&match=b");
  assertEquals(parseGetRequest(request).topics, [{
    match: "a",
    matchType: "exact",
  }, { match: "b", matchType: "exact" }]);
});

Deno.test("[parseGetRequest] should take the topics value from match array-param", async (_t) => {
  const request = new Request("http://localhost/?match[]=a&match[]=b");
  assertEquals(parseGetRequest(request).topics, [{
    match: "a",
    matchType: "exact",
  }, { match: "b", matchType: "exact" }]);
});

Deno.test("[parseGetRequest] should take the topics value from match_exact param", async (_t) => {
  const request = new Request("http://localhost/?match_exact=a");
  assertEquals(parseGetRequest(request).topics, [{
    match: "a",
    matchType: "exact",
  }]);
});

Deno.test("[parseGetRequest] should take the topics value from match_exact params", async (_t) => {
  const request = new Request("http://localhost/?match_exact=a&match_exact=b");
  assertEquals(parseGetRequest(request).topics, [{
    match: "a",
    matchType: "exact",
  }, { match: "b", matchType: "exact" }]);
});

Deno.test("[parseGetRequest] should take the topics value from match_exact array-param", async (_t) => {
  const request = new Request(
    "http://localhost/?match_exact[]=a&match_exact[]=b",
  );
  assertEquals(parseGetRequest(request).topics, [{
    match: "a",
    matchType: "exact",
  }, { match: "b", matchType: "exact" }]);
});

Deno.test("[parseGetRequest] should take the topics value from match_urlpattern param", async (_t) => {
  const request = new Request("http://localhost/?match_urlpattern=%2F%3Aid");
  assertEquals(parseGetRequest(request).topics, [{
    match: "/:id",
    matchType: "urlpattern",
  }]);
});

Deno.test("[parseGetRequest] should take the topics value from match_urlpattern params", async (_t) => {
  const request = new Request(
    "http://localhost/?match_urlpattern=%2F%3Aid&match_urlpattern=%2Fbooks%2F*",
  );
  assertEquals(parseGetRequest(request).topics, [{
    match: "/:id",
    matchType: "urlpattern",
  }, { match: "/books/*", matchType: "urlpattern" }]);
});

Deno.test("[parseGetRequest] should take the topics value from match_urlpattern array-param", async (_t) => {
  const request = new Request(
    "http://localhost/?match_urlpattern[]=%2F%3Aid&match_urlpattern[]=%2Fbooks%2F*",
  );
  assertEquals(parseGetRequest(request).topics, [{
    match: "/:id",
    matchType: "urlpattern",
  }, { match: "/books/*", matchType: "urlpattern" }]);
});

Deno.test("[parseGetRequest] should take the topics value from match_urlpattern_exact param", async (_t) => {
  const request = new Request("http://localhost/?match_urlpattern=%2F%3Aid");
  assertEquals(parseGetRequest(request).topics, [{
    match: "/:id",
    matchType: "urlpattern",
  }]);
});

Deno.test("[parseGetRequest] should take the topics value from match_urlpattern_exact params", async (_t) => {
  const request = new Request(
    "http://localhost/?match_urlpattern=%2F%3Aid&match_urlpattern=%2Fbooks%2F*",
  );
  assertEquals(parseGetRequest(request).topics, [{
    match: "/:id",
    matchType: "urlpattern",
  }, { match: "/books/*", matchType: "urlpattern" }]);
});

Deno.test("[parseGetRequest] should take the topics value from match_urlpattern_exact array-param", async (_t) => {
  const request = new Request(
    "http://localhost/?match_urlpattern[]=%2F%3Aid&match_urlpattern[]=%2Fbooks%2F*",
  );
  assertEquals(parseGetRequest(request).topics, [{
    match: "/:id",
    matchType: "urlpattern",
  }, { match: "/books/*", matchType: "urlpattern" }]);
});

Deno.test("[parseGetRequest] should default the lastEventId value to null", async (_t) => {
  const request = new Request("http://localhost/");
  assertEquals(parseGetRequest(request).lastEventId, null);
});

Deno.test("[parseGetRequest] should take the lastEventId value from header Last-Event-Id (priority 3)", async (_t) => {
  const request = new Request("http://localhost/", {
    headers: { "Last-Event-Id": "x" },
  });
  assertEquals(parseGetRequest(request).lastEventId, "x");
});

Deno.test("[parseGetRequest] should take the lastEventId value from param lastEventID param (priority 2)", async (_t) => {
  const request = new Request("http://localhost/?lastEventID=y", {
    headers: { "Last-Event-Id": "x" },
  });
  assertEquals(parseGetRequest(request).lastEventId, "y");
});

Deno.test("[parseGetRequest] should take the lastEventId value from param lastEventId param (priority 1)", async (_t) => {
  const request = new Request("http://localhost/?lastEventID=y&lastEventId=z", {
    headers: { "Last-Event-Id": "z" },
  });
  assertEquals(parseGetRequest(request).lastEventId, "z");
});

Deno.test("[parseGetRequest] should take the lastEventId value from param last_event_id param (priority 0)", async (_t) => {
  const request = new Request(
    "http://localhost/?last_event_id=zz&lastEventID=y&lastEventId=z",
    {
      headers: { "Last-Event-Id": "zz" },
    },
  );
  assertEquals(parseGetRequest(request).lastEventId, "zz");
});

Deno.test("[parsePostRequest] should take the topics value from topic body field", async (_t) => {
  const request = new Request("http://localhost/", {
    body: new URLSearchParams([["topic", "a"]]),
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    method: "POST",
  });
  assertEquals((await parsePostRequest(request)).topics, [{
    match: "a",
    matchType: "exact",
  }]);
});

Deno.test("[parsePostRequest] should accept a content type with parameters", async (_t) => {
  const request = new Request("http://localhost/", {
    body: new URLSearchParams([["topic", "a"]]),
    headers: {
      "Content-Type": "application/x-www-form-urlencoded;charset=UTF-8",
    },
    method: "POST",
  });
  assertEquals((await parsePostRequest(request)).topics, [{
    match: "a",
    matchType: "exact",
  }]);
});

Deno.test("[parsePostRequest] should reject a non-form content type", async (_t) => {
  const request = new Request("http://localhost/", {
    body: new URLSearchParams([["topic", "a"]]),
    headers: { "Content-Type": "application/json" },
    method: "POST",
  });
  assertEquals(await parsePostRequest(request), null);
});

Deno.test("[parsePostRequest] should take the topics value from topic body fields", async (_t) => {
  const request = new Request("http://localhost/", {
    body: new URLSearchParams([["topic", "a"], ["topic", "b"]]),
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    method: "POST",
  });
  assertEquals((await parsePostRequest(request)).topics, [{
    match: "a",
    matchType: "exact",
  }, { match: "b", matchType: "exact" }]);
});

Deno.test("[stampConnectionHeaders] should stamp the subscriber id and the original url", async (_t) => {
  const request = new Request("http://localhost/?topic=a");
  const stamped = stampConnectionHeaders(request);
  assertEquals(stamped.headers.get(SUBSCRIBER_ID_HEADER) !== null, true);
  assertEquals(
    stamped.headers.get(ORIGINAL_URL_HEADER),
    "http://localhost/?topic=a",
  );
});

Deno.test("[stampConnectionHeaders] should strip spoofed inbound hub headers", async (_t) => {
  const request = new Request("http://localhost/?topic=a", {
    headers: {
      [SUBSCRIBER_ID_HEADER]: "spoofed",
      [ORIGINAL_URL_HEADER]: "http://evil.example/?match=evil",
    },
  });
  const stamped = stampConnectionHeaders(request);
  assertNotEquals(stamped.headers.get(SUBSCRIBER_ID_HEADER), "spoofed");
  assertEquals(
    stamped.headers.get(ORIGINAL_URL_HEADER),
    "http://localhost/?topic=a",
  );
  assertEquals(parseGetRequest(stamped).originalTopics, [{
    match: "a",
    matchType: "exact",
  }]);
});

Deno.test("[stampConnectionHeaders] should stamp a fresh subscriber id on empty spoofed values", async (_t) => {
  const request = new Request("http://localhost/?topic=a", {
    headers: { [SUBSCRIBER_ID_HEADER]: "" },
  });
  const stamped = stampConnectionHeaders(request);
  assertEquals(stamped.headers.get(SUBSCRIBER_ID_HEADER) !== null, true);
  assertEquals(stamped.headers.get(SUBSCRIBER_ID_HEADER) !== "", true);
});

Deno.test("[scopeRequest] should create a new request", async (_t) => {
  const request = stampConnectionHeaders(
    new Request("http://localhost/?match_urlpattern=%2Fbooks%2F*"),
  );
  const targetTopic = { match: "/books/1", matchType: "exact" } as const;
  const scopedRequest = scopeRequest(request, targetTopic);
  assertNotEquals(request, scopedRequest);

  const parsed = parseGetRequest(scopedRequest);

  assertEquals(parsed.topics.length, 1, "should narrow to a single topic");
  assertEquals(
    parsed.topics[0].match,
    targetTopic.match,
    "should narrow to the given target topic",
  );
  assertEquals(
    Array.from(request.headers.entries()),
    Array.from(scopedRequest.headers.entries()),
    "should keep all the original headers",
  );
  assertEquals(
    request.method,
    scopedRequest.method,
    "should keep the original METHOD",
  );
  assertEquals(
    request.signal,
    scopedRequest.signal,
    "should thread the same signal instance",
  );
});
