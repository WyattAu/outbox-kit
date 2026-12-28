# AGENTS.md — outbox-kit

<!-- gen-agents-md v1 managed: begin (regenerate with scripts/gen-agents-md.py) -->
Generated 2026-12-09 from engineering-standards/estate.yml.

**What this is**: Transactional outbox; composed by ledger-kit.

| Registry | |
|---|---|
| area | net |
| status | core |
| crates.io | `outbox-kit` |
| site | https://outbox-kit.wyattau.com/ |
| docs tier | k |

**Canon**: validation ladder and invariants live in engineering-standards/
AGENTS.md; fleet rules in ~/.config/opencode/instructions/; key pattern
in the estate-keys skill. Dogfood before writing: `gh search code --owner WyattAu`.
<!-- gen-agents-md v1 managed: end -->

<!-- hand-authored: preserved on regeneration -->
## Hard rules

- (repo-specific rules; what would break if an agent ignored them?)

## Known traps

- (lessons that cost real debugging time)
<!-- end hand-authored -->

## Where the truth lives

| Concern | File |
|---|---|
| Repo purpose and usage | `README.md` |
| Pattern adoption | `PATTERN_ADOPTION.md` |
| Security policy | `SECURITY.md` |
| Supply-chain audits | `deny.toml` |
| CI gates | `.github/workflows/ci.yml` |
| Change log | `CHANGELOG.md` |
