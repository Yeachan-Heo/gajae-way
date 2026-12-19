# Contributing

## Pull requests

Target `dev`.

Merges to `dev` require:

- one exact-head approval from a write-access maintainer, and
- the **`Dev integration gate`** check.

Stacked pull requests whose base is another feature branch are validated against the current `dev` tip and report an **`Advisory stack snapshot`** check. That check is evidence only; stacked PRs get a `Dev integration gate` check once retargeted to `dev`.

## Re-review

Request re-review by posting a pull request comment whose entire content, after trimming leading and trailing whitespace, is exactly `/re-review`. Adding other text (even on another line) will not trigger a re-review.

## Ruleset bypass

Ruleset bypass: people whose role carries ruleset bypass permission, such as the repository owner and maintainers, may bypass these requirements when they explicitly choose to. Bypass is an explicit per-merge decision, never the default path; automation and agents acting on a maintainer account must not bypass unless that maintainer explicitly asks for it on the PR in question.
