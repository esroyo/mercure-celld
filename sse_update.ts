import { monotonicUlid as _ulid } from "@jsr/std__ulid";
import type { SseUpdateLike, SseUpdatePost, SseUpdateRow } from "./types.ts";

/**
 * Input of the constructor: the raw payload (`data`) is split once into
 * the `eventData` lines, so the rest of the class only deals with lines.
 */
type SseUpdateInit =
  & Partial<Omit<SseUpdateLike, "eventData" | "topic">>
  & Pick<SseUpdateLike, "topic">
  & { data?: string };

export class SseUpdate implements SseUpdateLike {
  eventData: SseUpdateLike["eventData"];
  eventId: SseUpdateLike["eventId"];
  eventType: SseUpdateLike["eventType"];
  eventRetry: SseUpdateLike["eventRetry"];
  id: SseUpdateLike["id"];
  private: SseUpdateLike["private"];
  topic: SseUpdateLike["topic"];

  constructor(
    {
      data,
      eventId,
      eventRetry,
      eventType,
      id,
      private: isPrivate,
      topic,
    }: SseUpdateInit,
    { ulid = _ulid }: { ulid?: () => string } = {},
  ) {
    this.id = id || ulid();
    this.topic = topic;
    this.eventData = data?.split(/\r\n|\r|\n/) ?? [];
    this.eventId = eventId ?? null;
    this.eventRetry = eventRetry ?? null;
    this.eventType = eventType ?? null;
    this.private = isPrivate ?? 0;
  }

  toString() {
    const textParts = [];
    if (this.eventId !== null) {
      textParts.push(`id: ${this.eventId}`);
    } else {
      textParts.push(`id: #${this.id}`);
    }
    for (const line of this.eventData) {
      textParts.push(`data: ${line}`);
    }
    if (this.eventType) {
      textParts.push(`event: ${this.eventType}`);
    }
    if (this.eventRetry) {
      textParts.push(`retry: ${this.eventRetry}`);
    }
    textParts.push("", "");
    return textParts.join("\n");
  }

  static async from(
    input:
      | SseUpdatePost
      | SseUpdateLike
      | (SseUpdateRow & Pick<SseUpdateLike, "topic">),
  ) {
    // SseUpdate instance
    if ("eventId" in input) {
      return new SseUpdate({
        ...input,
        data: input.eventData.join("\n"),
      });
    }
    // SseUpdate row
    if ("event_id" in input) {
      return new SseUpdate({
        data: input.event_data ?? undefined,
        id: input.id,
        eventId: input.event_id,
        eventRetry: Number(input.event_retry) || undefined,
        eventType: input.event_type,
        private: input.private,
        topic: input.topic,
      });
    }
    // SseUpdate POST body
    return new SseUpdate({
      data: input.data,
      eventId: input.id,
      eventRetry: Number(input.retry) || undefined,
      eventType: input.type,
      private: "private" in input && !!input.private ? 1 : 0,
      topic: input.topics[0].match,
    });
  }
}
