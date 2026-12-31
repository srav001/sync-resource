# Working on Sync Resource 3

Read [docs/usage.md](./docs/usage.md) before planning or changing library usage. For Solid, also read
[docs/solid.md](./docs/solid.md). These files ship under `node_modules/sync-resource/`.

## Public entrypoints

| Subpath of `sync-resource` | Source                  | Responsibility                              |
| -------------------------- | ----------------------- | ------------------------------------------- |
| `/contract`                | `src/contract/index.ts` | Feed definitions and codecs                 |
| `/shared`                  | `src/shared/index.ts`   | Wire protocol, errors, and shared utilities |
| `/server`                  | `src/server/index.ts`   | Promise server, logs, and transport sinks   |
| `/server/effect`           | `src/server/effect.ts`  | Effect v4 server                            |
| `/client/core`             | `src/client/core.ts`    | Promise client, cache, and transports       |
| `/client/effect`           | `src/client/effect.ts`  | Effect client and scoped lifetime           |
| `/client/solid`            | `src/client/solid.ts`   | Solid subscriptions and cleanup             |

`src/core/` owns the journal, routing, server and client kernels, row replica, pending-action ledger, and tab leader.
Keep adapter-specific logic outside the kernels.

## Five hard invariants

1. **The server is authoritative.** Feed/action checks enforce access on server paths; revocation removes affected
   state and fences cached data. Never treat a client key or cached row as proof of access.
2. **Snapshots and replay share a position.** A snapshot's `at` must describe what it covers. Apply changes within
   their epoch and revision order; resnapshot when replay cannot close the gap.
3. **An action receipt is not replica coverage.** Reconcile optimistic state only against authoritative changes or
   snapshot coverage. Preserve mutation identity across safe retries; do not silently retry an uncertain unsafe write.
4. **Durability is transactional.** When promising durable writes or outcomes, coordinate domain state, journal,
   receipts, and job registration in the backing transaction. Live-only events are never a durability mechanism.
5. **Keep the core portable and bounded.** No `node:*` imports in library source. Use host adapters for platform IO
   and preserve queue, frame, replay, and cache bounds, with explicit disposal and cancellation.

## Changes and verification

- Trace failures to the owning layer and fix the structural cause. Preserve public exports and compatibility-sensitive
  wire, cache, and coordination identifiers unless explicitly changing the contract.
- Use strict TypeScript and direct, typed APIs. Avoid unsafe assertions, unnecessary wrappers, and ignored rejections.
  Keep comments minimal: `EDGE_CASE:` or `PERF:` for non-obvious constraints, and `SAFETY:` only directly above a
  type assertion, saying why it holds.
- Never make performance worse. Every change keeps CPU time, memory, and allocations equal or lower on the paths it
  touches; prove hot-path changes with a before/after benchmark of the built code.
- Prove behavior changes with the smallest public-API regression test. Prioritize snapshot → optimistic action →
  authoritative coverage → reconnect/replay → reset. Update usage docs when public behavior changes.
- Use Node 22.18+ and pnpm 12.26.0. Run `pnpm run validate` before finishing; it checks, tests, and builds. Never edit
  `dist/` by hand. Before an authorized release, inspect `npm pack --dry-run` and confirm the version and npm account.
