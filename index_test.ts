import { assertEquals } from "@std/assert";

import handler from "./index.ts";

type DoFetch = {
  namespace: "pattern" | "single";
  name: string;
  request: Request;
};

type NamespaceHandler = (name: string, request: Request) => Response;

function createNamespace(
  namespace: DoFetch["namespace"],
  fetches: DoFetch[],
  handle: NamespaceHandler = () => new Response(null, { status: 200 }),
) {
  return {
    idFromName: (name: string) => ({ name }),
    get: (id: { name: string }) => ({
      fetch: (request: Request) => {
        fetches.push({ namespace, name: id.name, request });
        return handle(id.name, request);
      },
    }),
  };
}

function createEnv(
  handlers: { pattern?: NamespaceHandler; single?: NamespaceHandler } = {},
) {
  const fetches: DoFetch[] = [];
  const env = {
    PATTERN_TOPIC_USE_CASE: createNamespace(
      "pattern",
      fetches,
      handlers.pattern,
    ),
    SINGLE_TOPIC_USE_CASE: createNamespace("single", fetches, handlers.single),
    MULTI_TOPIC_USE_CASE: createNamespace("single", fetches, handlers.single),
  } as unknown as Env;
  return { fetches, env };
}

function createPostRequest(
  params: [string, string][],
  contentType = "application/x-www-form-urlencoded",
): Request {
  return new Request("http://localhost/", {
    method: "POST",
    headers: { "content-type": contentType },
    body: new URLSearchParams(params).toString(),
  });
}

Deno.test("[fetch] should reject a subscribe request with no topics", async () => {
  const { fetches, env } = createEnv();

  const response = await handler.fetch(new Request("http://localhost/"), env);

  assertEquals(response!.status, 400);
  assertEquals(fetches.length, 0);
});

Deno.test("[fetch] should reject a publish request with no topics", async () => {
  const { fetches, env } = createEnv();

  const response = await handler.fetch(createPostRequest([]), env);

  assertEquals(response!.status, 400);
  assertEquals(fetches.length, 0);
});

Deno.test("[fetch] should notify the pattern DO before publishing to the single-topic DO", async () => {
  const { fetches, env } = createEnv();

  const response = await handler.fetch(
    createPostRequest([["topic", "/a"], ["data", "hi"]]),
    env,
  );

  assertEquals(response!.status, 200);
  assertEquals(
    fetches.map((f) => `${f.namespace}:${f.name}`),
    ["pattern:pattern-topic", "single:/a"],
  );
  const forwarded = new URLSearchParams(await fetches[1].request.text());
  assertEquals(forwarded.get("topic"), "/a");
  assertEquals(forwarded.getAll("data"), ["hi"]);
});

Deno.test("[fetch] should fan a publish out to one single-topic DO per topic", async () => {
  const { fetches, env } = createEnv();

  const response = await handler.fetch(
    createPostRequest([
      ["topic", "/a"],
      ["topic", "/b"],
      ["data", "hi"],
    ]),
    env,
  );

  assertEquals(response!.status, 200);
  assertEquals(
    fetches.filter((f) => f.namespace === "pattern").length,
    2,
  );
  assertEquals(
    fetches.filter((f) => f.namespace === "single").map((f) => f.name).sort(),
    ["/a", "/b"],
  );
});

Deno.test.each([
  [
    "non-ok response",
    () => new Response("pattern broke", { status: 503 }),
    503,
  ],
  [
    "network error",
    () => {
      throw new TypeError("Network request failed");
    },
    502,
  ],
])(
  "[fetch] should fail the publish when the pattern DO fails (%s)",
  async (_desc, failingHandler, expectedStatus) => {
    const { fetches, env } = createEnv({ pattern: failingHandler });

    const response = await handler.fetch(
      createPostRequest([["topic", "/a"]]),
      env,
    );

    assertEquals(response!.status, expectedStatus);
    assertEquals(
      fetches.map((f) => `${f.namespace}:${f.name}`),
      ["pattern:pattern-topic"],
    );
  },
);

Deno.test("[fetch] should reject a publish request with an unsupported content type", async () => {
  const { fetches, env } = createEnv();

  const response = await handler.fetch(
    createPostRequest([["topic", "/a"]], "application/json"),
    env,
  );

  assertEquals(response!.status, 400);
  assertEquals(fetches.length, 0);
});
