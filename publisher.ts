import { monotonicUlid as _ulid } from "@jsr/std__ulid";
import type { PublisherLike } from "./types.ts";
import { parsePostRequest } from "./utils.ts";

export class Publisher implements PublisherLike {
  id: PublisherLike["id"];
  content: PublisherLike["content"];

  constructor(
    { id, content }:
      & Partial<Pick<PublisherLike, "id">>
      & Required<Pick<PublisherLike, "content">> = { content: { topics: [] } },
    { ulid = _ulid }: { ulid?: () => string } = {},
  ) {
    this.id = id || ulid();
    this.content = content;
  }

  get topics() {
    return this.content.topics;
  }

  get topic() {
    return this.content.topics[0]?.match;
  }

  async isAuthorized(options: { topic: string }) {
    // TODO
    return true;
  }

  static async from(request: Request) {
    const content = await parsePostRequest(request);
    if (!content) throw new Error("Bad Request");
    return new Publisher({ content });
  }
}
