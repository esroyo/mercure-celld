import { assertEquals, assertThrows } from "@std/assert";
import {
  Subscriber,
  SubscriberMultiTopic,
  SubscriberPatternTopic,
  SubscriberSingleTopic,
} from "./subscriber.ts";

Deno.test("[Subscriber] should keep the full topics list and expose the first as topic", async () => {
  const subscriber = await Subscriber.from(
    new Request("http://localhost/?match=a&match=b"),
  );
  assertEquals(subscriber.topics.length, 2);
  assertEquals(subscriber.topics[0].match, "a");
  assertEquals(subscriber.topics[1].match, "b");
  assertEquals(subscriber.topic, "a");
});

Deno.test.each([
  ["multiple exact topics", {
    topics: [{ match: "a", matchType: "exact" }, {
      match: "b",
      matchType: "exact",
    }],
  }],
  ["duped exact topic", {
    topics: [{ match: "a", matchType: "exact" }, {
      match: "a",
      matchType: "exact",
    }],
  }],
  ["non-exact topic", { topics: [{ match: "foo*", matchType: "urlpattern" }] }],

  ["exact topic mixed with non-exact topic", {
    topics: [{ match: "a", matchType: "exact" }, {
      match: "foo*",
      matchType: "urlpattern",
    }],
  }],
])(
  "[SubscriberSingleTopic] should not construct when given %s",
  async (_desc, params) => {
    assertThrows(() => new SubscriberSingleTopic(params));
  },
);

Deno.test("[SubscriberSingleTopic] should construct when given an exact topic", async () => {
  const _subscriber = await SubscriberSingleTopic.from(
    new Request("http://localhost/?match=a"),
  );
});

Deno.test.each([
  ["single exact topic", { topics: [{ match: "a", matchType: "exact" }] }],
  ["duped exact topic", {
    topics: [{ match: "a", matchType: "exact" }, {
      match: "a",
      matchType: "exact",
    }],
  }],
  ["duped exact topics", {
    topics: [{ match: "a", matchType: "exact" }, {
      match: "b",
      matchType: "exact",
    }, { match: "a", matchType: "exact" }],
  }],
  ["non-exact topic", { topics: [{ match: "foo*", matchType: "urlpattern" }] }],
  [
    "exact topic mixed with non-exact topic",
    {
      topics: [{ match: "a", matchType: "exact" }, {
        match: "b",
        matchType: "exact",
      }, {
        match: "foo*",
        matchType: "urlpattern",
      }],
    },
  ],
])(
  "[SubscriberMultiTopic] should not construct when given %s",
  async (_desc, params) => {
    assertThrows(() => new SubscriberMultiTopic(params));
  },
);

Deno.test.each([
  ["2 exact topics", "/?match=a&match=b"],
  ["+2 exact topics", "/?match=a&match=b&match=c"],
])(
  "[SubscriberMultiTopic] should construct when given %s",
  async (_desc, params) => {
    const _subscriber = await SubscriberMultiTopic.from(
      new Request(new URL(params, "http://localhost")),
    );
  },
);

Deno.test.each([
  ["no topics", { topics: [] }],
  ["single exact topic", { topics: [{ match: "a", matchType: "exact" }] }],
  ["2 exact topics", {
    topics: [{ match: "a", matchType: "exact" }, {
      match: "b",
      matchType: "exact",
    }],
  }],
  [
    "exact topic mixed with non-exact topic",
    {
      topics: [{ match: "a", matchType: "exact" }, {
        match: "b",
        matchType: "exact",
      }, {
        match: "foo*",
        matchType: "urlpattern",
      }],
    },
  ],
])(
  "[SubscriberPatternTopic] should not construct when given %s",
  async (_desc, params) => {
    assertThrows(() => new SubscriberPatternTopic(params));
  },
);

Deno.test.each([
  ["single non-exact topic", {
    topics: [{ match: "foo*", matchType: "urlpattern" }],
  }],
  ["+2 non-exact topics", {
    topics: [{ match: "foo*", matchType: "urlpattern" }, {
      match: "/other/:id",
      matchType: "urlpattern",
    }],
  }],
])(
  "[SubscriberPatternTopic] should construct when given %s",
  async (_desc, params) => {
    const _subscriber = new SubscriberPatternTopic(params);
  },
);

Deno.test.each([
  [
    "absolute pattern vs absolute topic",
    {
      topics: [{
        match: "https://example.com/books/:id",
        matchType: "urlpattern",
      }],
    },
    "https://example.com/books/42",
    true,
  ],
  [
    "absolute pattern vs absolute topic with trailing slash",
    {
      topics: [{
        match: "https://example.com/books/:id",
        matchType: "urlpattern",
      }],
    },
    "https://example.com/books/42/",
    false,
  ],
  [
    "absolute pattern vs relative topic",
    {
      topics: [{
        match: "https://example.com/books/:id",
        matchType: "urlpattern",
      }],
    },
    "/books/42",
    false,
  ],
  [
    "absolute pattern vs foreign-origin topic",
    {
      topics: [{
        match: "https://example.com/books/:id",
        matchType: "urlpattern",
      }],
    },
    "https://example.org/books/42",
    false,
  ],
  [
    "relative pattern vs relative topic",
    { topics: [{ match: "/books/*", matchType: "urlpattern" }] },
    "/books/1",
    true,
  ],
  [
    "relative pattern vs topic on hub origin",
    { topics: [{ match: "/books/*", matchType: "urlpattern" }] },
    "http://localhost/books/1",
    true,
  ],
  [
    "relative pattern vs topic on hub origin but different scheme",
    { topics: [{ match: "/books/*", matchType: "urlpattern" }] },
    "https://localhost/books/1",
    false,
  ],
  [
    "relative pattern vs topic on foreign origin",
    { topics: [{ match: "/books/*", matchType: "urlpattern" }] },
    "https://evil.test/books/1",
    false,
  ],
  [
    "relative pattern vs sibling path",
    { topics: [{ match: "/books/*", matchType: "urlpattern" }] },
    "/authors/2",
    false,
  ],
  [
    "rootless relative pattern vs rootless relative topic",
    { topics: [{ match: "foo*", matchType: "urlpattern" }] },
    "foobar",
    true,
  ],
  [
    "rootless relative pattern vs non-matching topic",
    { topics: [{ match: "foo*", matchType: "urlpattern" }] },
    "barfoo",
    false,
  ],
  [
    "unparseable topic",
    { topics: [{ match: "/books/*", matchType: "urlpattern" }] },
    "https://exa mple.com/books/1",
    false,
  ],
])(
  "[SubscriberPatternTopic.test] %s",
  async (_desc, params, topic, expected) => {
    const subscriber = new SubscriberPatternTopic(params);
    assertEquals(subscriber.test(topic), expected);
  },
);

Deno.test("[SubscriberPatternTopic.test] should match any of its urlpattern patterns", async () => {
  const subscriber = await SubscriberPatternTopic.from(
    new Request(
      "http://localhost/?match_urlpattern=https://example.com/books/:id&match_urlpattern=/books/*",
    ),
  );
  assertEquals(subscriber.test("/authors/2"), false);
  assertEquals(subscriber.test("https://example.org/books/42"), false);
  assertEquals(subscriber.test("https://example.com/books/42"), true);
  assertEquals(subscriber.test("/books/123"), true);
});

Deno.test("[SubscriberPatternTopic] should not construct when given an invalid urlpattern", () => {
  assertThrows(
    () =>
      new SubscriberPatternTopic({
        topics: [{ match: "/(", matchType: "urlpattern" }],
      }),
  );
});
