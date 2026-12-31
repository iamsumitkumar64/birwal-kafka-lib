# Agent Instructions (`@birwal/kafka`)

## Project Overview
`@birwal/kafka` is a lightweight, ESM-only, TypeScript-first Kafka wrapper built on `kafkajs` (`peerDependency`).

## Repository Structure & Code Flow (FSD + DDD)
Strict top-down dependency flow: **`src/index.ts` → `app` → `features` → `entities` → `shared`**
- `src/index.ts` — Public package entrypoint (`tsdown.config.ts`)
- `src/app/` — Composition root (`createKafka`)
- `src/features/` — `publish/` and `consume/` use cases
- `src/entities/` — `event/` domain types and `createEventRegistry`
- `src/shared/` — `codec.ts`, `errors.ts`, `headers.ts`

---

## Engineering Rules

### 1. Architecture & Code Flow
1. **Strict Layering:** Never import upward (e.g., `shared` must not import from `entities`, `features`, or `app`; `entities` must not import from `features` or `app`).
2. **No Cross-Feature Imports:** Sibling features (`features/publish/` and `features/consume/`) must remain independent and never import from each other.
3. **Single Composition Root:** Keep `new Kafka(...)` and client/consumer lifecycle tracking inside `src/app/create-kafka.ts`; do not instantiate `Kafka` in `features/`, `entities/`, or `shared/`.
4. **Sanitize Forwarded Configs:** Always strip `@birwal/kafka`-specific options (e.g., `registry`, `producerConfig`, `onError`, `onTombstone`, `fromBeginning`) before forwarding config objects to `kafkajs`.

### 2. Code Consistency & Style
5. **Preserve Existing Style & Naming:**
   - Use `kebab-case` filenames (`event-registry.ts`), `create*` factory functions (`createKafka`, `createEventRegistry`, `createPublisher`, `createSubscriber`), and explicit named exports in `src/index.ts`.
   - Use domain-exact, self-documenting names (e.g., `serializeJson` / `deserializeJson`, `normalizeHeaderValue`, `startConsumer`, `commitNextOffset`, `definitions`) instead of vague names (`encodePayload`, `map`, `boot`) or single-letter variables (`c`).
6. **Keep Code Minimal & Closure-Safe:**
   - Avoid `this` coupling on returned factory objects (call sibling closure functions directly so destructuring like `const { produce } = kafka` is safe).
   - Share common paths (e.g., `register` delegates to `registerMany`; `ProduceOptions extends BatchMessage`) and avoid single-use wrapper helpers.
7. **ESM & TypeScript Strictness:**
   - Use explicit `.js` extensions on all relative imports (`./codec.js`).
   - Use `import type` or inline `type` for type-only imports (`verbatimModuleSyntax: true`).
   - Satisfy `strict: true` and `noUncheckedIndexedAccess: true`; avoid `any` outside generic constraint defaults (`EventMap`) or internal type-erased maps.
8. **Reuse Shared Helpers:** Keep serialization in `shared/codec.ts`, header normalization in `shared/headers.ts`, and error classes in `shared/errors.ts`—never duplicate this logic in `publish/` or `consume/`.
9. **Zero Bloat:** Do not add runtime dependencies (`kafkajs` must remain a `peerDependency`).

### 3. KafkaJS Safety & Runtime Invariants
10. **Producer Invariants (`publish.ts`):**
    - Keep `defaultProducerConfig` (`idempotent: true`, `maxInFlightRequests: 5`) and `acks: -1` on `send()`.
    - Encode and validate all batch messages **before** calling `ensureConnected()` so invalid payloads fail fast without opening a broker connection.
    - Guard `connect()` / `disconnect()` with `connectionId` so a resolving `connect()` cannot mark a disconnected producer as connected.
    - Short-circuit `produceBatch(event, [])` after checking `registry.has(event)` without calling the broker.
11. **Consumer Invariants (`consume.ts`):**
    - Always run with `autoCommit: false` and commit `(BigInt(offset) + 1n).toString()` **only after** `handler()` or `onTombstone()` resolves.
    - Track `startPromise` alongside `started` so concurrent `start()` calls are deduplicated, failed `start()` attempts can be retried cleanly, and `stop()` awaits any in-flight startup.
12. **Registry & Codec Invariants (`event-registry.ts`, `codec.ts`):**
    - Keep `registerMany()` atomic: validate all event names before mutating `definitions`.
    - Reject duplicate or unknown event names with `KafkaLibError`.
    - Reject non-JSON-serializable values (`undefined`, functions, symbols) and invalid JSON/schema validation with `SerializationError`; keep `Buffer` passthrough consistent with `deserializeJson`.

### 4. TSDoc, Docs & Verification
13. **TSDoc / IntelliSense Hover Docs:** Every exported function, interface, type, error class, constant, and option field in `src/` MUST include `/** ... */` TSDoc with a concise summary, `@param` / `@returns` / `@throws` tags, and `@example` blocks on entrypoints so consumers get rich hover documentation in `dist/index.d.ts`.
14. **Keep Docs Synced:** When changing public exports, defaults, or edge-case behavior, update `README.md` and `CHANGELOG.md` to match.
15. **Verification Gates:** Run `npm run typecheck`, `npm run build`, and `npm pack --dry-run` before publishing or merging.
