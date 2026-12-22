# Working on Pebble

Pebble is a Go key-value store inspired by LevelDB and RocksDB. This fork
tracks upstream development in `cockroachdb/pebble`.

## Branches

- Work on `dev`. Integrate selected upstream changes here and test them before release.
- Keep `master` as the upstream mirror. A daily workflow fast-forwards it.
- Reserve `main` for releases from `dev` through pull requests.

## Development

Use Go 1.27.5 to match CI and the module requirement. Run `just` to list the
available recipes.

| Task | Command |
| --- | --- |
| Test the root package with invariants | `just PKG=. test` |
| Run all tests with invariants | `just test` |
| Run a specific test | `just PKG=./internal/metamorphic TESTS='^TestMeta$' test` |
| Run the race detector as in CI | `just TAGS= testrace` |
| Run Pebble and strict Go lint checks | `just lint` |
| Run the strict Go profile alone | `just golangci-lint` |
| Reject new findings relative to `origin/dev` | `just lint-new-findings` |
| Review call relationships | `just complexity --summary` |
| Check workflow rules | `just complexity-audit` |
| Check modules and formatting from a clean tree | `just mod-tidy-check format-check` |

The strict profile uses golangci-lint 2.16.0 on the default and `invariants`
builds and the nested `internal/devtools` module. Complexity is a separate CLI.
Existing findings are still being resolved. Until the strict profile passes,
`just lint-new-findings [BASE]` compares the working tree with a base revision
and fails on any finding that the change introduces, even if the total falls.
It matches findings by rule, file, message and source line, so moved code does
not count as new. CI runs it on pushes and pull requests. It also compares the
complexity audit when the `complexity` CLI is installed, which CI does not do,
so run it locally before you push.

Fix findings rather than suppressing them. If a suppression is unavoidable,
scope it to one statement with a `//nolint:<linter> // <reason>` comment on its
own line. Add an exception to `.golangci.yml` only for a real reason that the
comment next to it states: the fix would make the code worse, would make
upstream backports hard, or the code can not change. Convenience is not a
reason. These exceptions keep the v2 fork close to upstream; a v3 package
starts from the strict profile without them.

To regenerate expected output for a data-driven test, run
`go test -tags invariants ./<package> --rewrite` and inspect the resulting diff.
Use `just generate` for generated source files.

## Maintenance

See [docs/maintenance.md](docs/maintenance.md) for provenance, upstream
integration, routine maintenance and release evidence.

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
