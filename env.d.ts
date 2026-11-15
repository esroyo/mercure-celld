/**
 * Deno-friendly globals for the Workers runtime.
 *
 * The generated `worker-configuration.d.ts` (from `wrangler types`) conflicts
 * with Deno's built-in DOM lib, so it is not loaded here. Instead, the runtime
 * API types come from `@cloudflare/workers-types` (whose globals merge cleanly
 * with Deno's), and only the project-specific `Env` is declared by hand.
 *
 * Keep this file in sync with `wrangler.jsonc`. Regenerate the (unreferenced)
 * `worker-configuration.d.ts` with `wrangler types --include-runtime false` if
 * you need the full generated bindings as a reference.
 */
import type {
  D1Database,
  DurableObjectNamespace,
} from "@cloudflare/workers-types";

declare global {
  interface Env {
    DB: D1Database;
    AWS_REGION: string;
    AWS_SECRET_ACCESS_KEY: string;
    AWS_ACCESS_KEY_ID: string;
    AWS_ENDPOINT_URL_S3: string;
    BUCKET_NAME: string;
    S3_ENDPOINT: string;
    CELLD_BUCKET: string;
    SINGLE_TOPIC_USE_CASE: DurableObjectNamespace;
    MULTI_TOPIC_USE_CASE: DurableObjectNamespace;
    PATTERN_TOPIC_USE_CASE: DurableObjectNamespace;
  }
}
