# Working on Pebble

Pebble is a Go key-value store inspired by LevelDB and RocksDB. This fork
tracks upstream development in `cockroachdb/pebble`.

## Branches

- Work on `dev`. Integrate selected upstream changes here and test them before release.
- Keep `master` as the upstream mirror. A daily workflow fast-forwards it.
- Reserve `main` for releases from `dev` through pull requests.

## Development

Use Go 1.26 to match CI. Run `just` to list the available recipes.

| Task | Command |
| --- | --- |
| Test the root package with invariants | `just PKG=. test` |
| Run all tests with invariants | `just test` |
| Run a specific test | `just PKG=./internal/metamorphic TESTS='^TestMeta$' test` |
| Run the race detector as in CI | `just TAGS= testrace` |
| Run lint checks | `just lint` |
| Check modules and formatting from a clean tree | `just mod-tidy-check format-check` |

To regenerate expected output for a data-driven test, run
`go test -tags invariants ./<package> --rewrite` and inspect the resulting diff.
Use `just generate` for generated source files.

## Repository skills

Read the relevant `SKILL.md` under `.agent/skills/` for code review, bug
investigation, or documentation audits. The audit skills refer to helper
agents by name. Their instructions live in `.agent/skills/<name>.md`.

## Commits and pull requests

- Sign commits and use a concise Conventional Commit subject.
- In the pull request description, explain the previous behavior, what changed,
  and why. Summarize each commit for a multi-commit pull request.
- Use Markdown and enclose identifiers in backticks.
- Include a test plan only when requested.

## Communication

Be direct and honest. Explain incorrect assumptions, suggest better alternatives
when useful, and distinguish verified results from remaining uncertainty.
