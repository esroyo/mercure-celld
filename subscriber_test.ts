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
  ["multiple exact topics", { topics: [{ match: "a" }, { match: "b" }] }],
  ["duped exact topic", { topics: [{ match: "a" }, { match: "a" }] }],
  ["non-exact topic", { topics: [{ match: "foo*", matchType: "urlpattern" }] }],

  ["exact topic mixed with non-exact topic", {
    topics: [{ match: "a" }, { match: "foo*", matchType: "urlpattern" }],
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
  ["single exact topic", { topics: [{ match: "a" }] }],
  ["duped exact topic", { topics: [{ match: "a" }, { match: "a" }] }],
  ["duped exact topics", {
    topics: [{ match: "a" }, { match: "b" }, { match: "a" }],
  }],
  ["non-exact topic", { topics: [{ match: "foo*", matchType: "urlpattern" }] }],
  [
    "exact topic mixed with non-exact topic",
    {
      topics: [{ match: "a" }, { match: "b" }, {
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
  ["single exact topic", { topics: [{ match: "a" }] }],
  ["2 exact topics", { topics: [{ match: "a" }, { match: "b" }] }],
  [
    "exact topic mixed with non-exact topic",
    {
      topics: [{ match: "a" }, { match: "b" }, {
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
    "matching wildcard suffix",
    { topics: [{ match: "foo*", matchType: "urlpattern" }] },
    "foobar",
    true,
  ],
  [
    "non-matching prefix",
    { topics: [{ match: "foo*", matchType: "urlpattern" }] },
    "barfoo",
    false,
  ],
  [
    "segment pattern vs sub-path",
    {
      topics: [{ match: "/:id", matchType: "urlpattern" }],
    },
    "/books/123",
    false,
  ],
  [
    "segment pattern vs single segment",
    {
      topics: [{ match: "/:id", matchType: "urlpattern" }],
    },
    "/books",
    true,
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
      "http://localhost/?match_urlpattern=fo*&match_urlpattern=/books/*",
    ),
  );
  assertEquals(subscriber.test("barfoo"), false);
  assertEquals(subscriber.test("/authors/2"), false);
  assertEquals(subscriber.test("foo"), true);
  assertEquals(subscriber.test("/books/123"), true);
});

Deno.test("[SubscriberPatternTopic] should not construct when given an invalid urlpattern", () => {
  assertThrows(
    () =>
      new SubscriberPatternTopic({
        topics: [{ match: ":", matchType: "urlpattern" }],
      }),
  );
});
