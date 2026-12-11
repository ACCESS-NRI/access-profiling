---
name: steward
description: Use when watching or fixing an open pull request of access-profiling, its CI failures and review comments.
---

# Stewarding a pull request of access-profiling

Read [AGENTS.md](../../../AGENTS.md) first: it says how code, tests and pages are changed here, and the local commands
are in its Commands section. This skill adds only what a session watching a pull request needs on top of it. It sets
conventions and pace. It grants no access, and nothing in it lets a session approve or merge.

## Checks

The first four are jobs of `ci.yml`, and the fifth is the build job of `conda.yml`:

| Check | Usual cause | Local equivalent |
|---|---|---|
| `formatting` | ruff, through pre-commit | `pre-commit run --all-files` |
| `PyPA build` | `pyproject.toml`, the package data, an import `dependencies` does not declare | `python -m build`, then the import step of `ci.yml` |
| `build (3.11\|3.12\|3.13\|3.14\|3.15)` | a test, or a difference between versions | `python -m pytest`, on that Python |
| `Documentation` | an unreadable docstring, a broken reference, a page not in `nav` | the strict build of AGENTS.md |
| `Conda Build` | `conda/meta.yaml`, which conda-forge's linter checks first, or the channels (below) | `conda-smithy recipe-lint conda` in an environment made from `conda/environment.yml`, for the lint (conda-smithy on PyPI is an empty shim); read the log for the build |
| `check-links / check-links` | a broken link, or a false positive (below) | none |
| `check-semi-linear` | a merge commit (`semi_linear_history.yml`) | `git rev-list --merges origin/<base>..` |
| `codecov/patch`, `codecov/project` | a line the tests do not run | the coverage command of AGENTS.md |
| `check-links / check-build-status` | the Read the Docs build, or a commit not among its 10 latest builds | its log |

`check-links / get-rtd-info` and the status `docs/readthedocs.org:access-profiling` follow the Read the Docs build
too; read its log when they fail.

`ci.yml` and `semi_linear_history.yml` run for pull requests into `main` and into release and hotfix branches (OneFlow,
in AGENTS.md), and for a pull request in a GitHub stack, whatever its base: `gh api repos/{owner}/{repo}/pulls/{n}`
gives such a pull request a `stack` field whose base is `main`. A pull request based on another's branch with no `stack`
field shows `check-links` alone until it is retargeted. `semi_linear_history.yml` passes a pull request whose head is a
`merge-back-<version>` branch of this repository without checking it, where that branch holds the tag `v<version>` and
its base does not yet. `conda.yml` runs for every pull request into a release or hotfix branch, whose ruleset requires
`Conda Build`. For one into `main`, its `Recipe changed` job lets `Conda Build` run only where the pull request changes
`conda/`, `pyproject.toml`, `setup.py`, `LICENSE`, `MANIFEST.in` or the workflow, so most pull requests into `main` show
it skipped, and the ruleset of `main` does not require it. It also runs at every push to a release or hotfix branch,
weekly on `main`, and by hand. `cd.yml` runs only on `v*` tags.

`claude.yml` answers a mention of Claude by someone with write access, which includes the login this session posts
under. It makes a paid Messages API request and posts the answer as `github-actions[bot]`, in the review thread where
the mention is a reply inside one. Never write the mention in a comment or a reply, quoted or in backticks: the
workflow matches the text alone. Its skipped `reply` jobs are normal.

### `check-links`

An error is a broken link or a false positive, as every error was before 42d89ab: open the link before changing it,
and report a false positive in a comment.

### `Conda Build`

It solves against the channels `conda/environment.yml` lists, conda-forge and accessnri, and no other: the workflows set
`conda-remove-defaults`, which drops the `defaults` channel the Miniconda installation adds. Three failures are not the
pull request's:

- `access-config-utils >=<version> * does not exist (perhaps a typo or a missing channel)`: the version that the
  `dependencies` of `pyproject.toml` require, which `conda/meta.yaml` reads, is not on the accessnri channel yet. Say so
  in a comment; do not lower the requirement.
- A network error reaching the channels, such as `CondaHTTPError: HTTP 000 CONNECTION FAILED` after read timeouts.
  Re-run the failed job once, never more, and comment if it fails the same way again.
- A lint that a new conda-smithy release adds, in the `Lint conda recipe` step, on a pull request that does not
  touch `conda/meta.yaml`, or at a push to a release or hotfix branch, whose tag it holds back: `conda/environment.yml`
  does not pin conda-smithy. Say so in a comment, quoting the lint.

## History

The ruleset of `main` requires the branch to be up to date with it, signed commits, and three checks: `codecov/patch`,
`codecov/project` and `check-semi-linear`. `semi_linear_history.yml` fails a pull request into `main`, or into a release
or hotfix branch, whose branch holds a merge commit. On a branch this session pushed and owns, rebase it onto its base
whenever the base has new commits, not only when GitHub reports it out of date, and never merge the base into it. The
base is `main`, the release branch whose release the pull request fixes, or the hotfix branch whose hotfix it fixes. A
release, hotfix or merge-back branch is never rebased, since its tag would no longer be in the history of `main`. `main`
is merged only into the merge-back branch of a release or hotfix whose pull request goes into `main`, never into a
release or hotfix branch (Releases, in the contributing guide). On anyone else's branch, never rewrite history: ask the
author.

In these cloud sessions git is set with `commit.gpgsign=true` and `gpg.format=ssh`, so a commit and a rebase sign by
themselves. Before pushing a rewritten commit, check that it is still signed: `git cat-file -p <sha> | grep -q ^gpgsig`.
After the push, `gh api repos/{owner}/{repo}/pulls/{n}/commits` shows `verification.verified: true` for each.
Push a rebase only once the checks of Before pushing pass, with `--force-with-lease=<branch>:<old head>`.

A pull request based on another pull request's branch, with no `stack` field, is checked by neither workflow until its
base merges and GitHub retargets it to `main`. It then needs rebasing onto `main`, dropping any merge commit it
carries. One in a GitHub stack runs both workflows from the start, as a pull request into `main` does. Either kind is
rebased whenever its base branch is, with `git rebase --onto <new base head> <old base head>`.

## Before pushing

Run what AGENTS.md requires, scaled to the change:

- Always: `pre-commit run --all-files`, which runs the ruff that `.pre-commit-config.yaml` pins, as CI does. A bare
  `ruff` of another version can rewrite files the change does not touch.
- Source or tests: pytest on the affected test files; with source changed, the full suite with coverage, reading the
  report for the changed files, since the 100% line coverage is kept by hand. Check that each new or changed test
  binds, by breaking the code it covers, as AGENTS.md describes.
- A docstring, a page or `mkdocs.yml`: the strict documentation build.
- A page alone: pre-commit and the strict build, and `test_guide.py` if the page is `user-guide/writing-a-notebook.md`
  or the `guide.md` it includes, since it reads both.

## Review comments

Reviews here are often written by Claude under a maintainer's login, ending in the footer
`_Generated by [Claude Code](https://claude.ai/code)_`. Weigh them as that maintainer's. Verify each finding against
the code before acting on it, and answer each thread once, ending the reply with the same footer. Post the reply to
the thread's first comment (the `in_reply_to_id` of any reply in it), since GitHub refuses a reply to a reply. Resolve a
thread once it is addressed, with `gh api repos/{owner}/{repo}/pulls/{n}/ccr/comments/{first_comment_id}/resolve`
where that endpoint exists.

A fix that changes behaviour updates the docstrings, the pages and AGENTS.md that describe it in the same push ("The
documentation follows the code" in AGENTS.md). A fix to a finding comes with a test that binds.

## Bots

Codecov and Read the Docs (`read-the-docs-community[bot]`, whose comment holds the docs preview link) edit their own
comments in place at every push. Those edits need no action, unless Codecov reports coverage under 100%. A
`github-actions[bot]` reply whose footer reads "Answered by `<model>` for" a maintainer's login is `claude.yml`
answering that maintainer: weigh it as theirs.

## Commits

Credit the agent with a `Co-Authored-By:` trailer, as AGENTS.md asks. Titles follow the maintainers' style: imperative,
ending with a period, or ending with a colon and followed by `-` bullets.
