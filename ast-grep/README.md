# ast-grep rules

Structural lint rules that encode codebase conventions oxlint cannot easily
express. They run locally via `bun run lint:check` and `make lint`.

## Rules

| Rule                 | Why                                                                                 |
| -------------------- | ----------------------------------------------------------------------------------- |
| `k6-no-fetch-ts`     | Load tests send requests through `k6/http` so k6 records timings, tags, and checks. |
| `k6-no-nodejs-ts`    | k6 scripts run in the k6 runtime. Node built-ins are unavailable there.             |
| `multiline-jsdoc-ts` | JSDoc is a multi-line block: `/**` on its own line, then `*` lines, then `*/`.      |

## Adding a rule

1. Add `ast-grep/rules/<id>.yml` (one per language where relevant).
2. Add `ast-grep/rule-tests/<id>-test.yml` with `valid` / `invalid` snippets.
3. Run `bun run lint:check`.
