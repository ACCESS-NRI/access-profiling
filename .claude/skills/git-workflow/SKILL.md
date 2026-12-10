---
name: git-workflow
description: The git workflow of access-profiling (OneFlow, with one long-lived branch, main). Use when starting a branch, choosing the base of a pull request, signing commits, bringing a branch up to date with its base, taking in a commit someone else pushed to it, merging a pull request, or when a release branch, a hotfix branch or a tag comes up.
---

# The git workflow

From release 1.0 on, the project follows
[OneFlow](https://www.endoflineblog.com/oneflow-a-git-branching-model-and-workflow), in its variant with one long-lived
branch, `main`. The Commands section of `AGENTS.md` holds the rules. The contributing page of the developer guide
(`documentation/docs/pages/developer-guide/contributing.md`) gives people the commands. This guide says what an agent
does at each step. The guides to opening and reviewing a pull request
([`.claude/skills/create-pr/SKILL.md`](../create-pr/SKILL.md),
[`.claude/skills/review-pr/SKILL.md`](../review-pr/SKILL.md)) leave all of it to this one.

## Branch and base

Work on a feature branch, or on the branch your harness names. Its name is free, except for the prefixes `release/` and
`hotfix/`. It starts from the tip of the branch its pull request goes into, its base:

- `main`, for a change to the next release;
- `release/<version>`, for a fix that a release being prepared needs;
- `hotfix/<version>`, for a fix to a published release, once a maintainer has cut that branch from the release's tag.

```bash
git fetch origin
git switch -c <branch> origin/<base>
```

Never commit to a base itself.

## Commits

Every base takes only signed commits. Sign each commit (`git commit -S`), unless `commit.gpgsign` already does. Before
you push a commit you rewrote, check that it is still signed: `git cat-file -p <sha> | grep -q ^gpgsig`.

## Bringing a branch up to date

The rulesets of `main` and of the release and hotfix branches require a pull request's branch to be up to date with its
base before it merges. `semi_linear_history.yml` fails a branch that contains a merge commit. Bring the branch up to
date by rebasing it onto its base:

```bash
git fetch origin
git rebase -S origin/<base>
git push --force-with-lease --force-if-includes
```

A rebase makes new commits, so `-S` signs them unless `commit.gpgsign` already does. Never merge the base into the
branch, and never use the "Update branch" button, which adds a merge commit by default.

If a push is refused because the branch on GitHub holds a commit you lack, such as a suggestion committed from the
review, take it in with `git pull --rebase -S` and push again. Never force over it.

A branch whose base is another pull request's branch is rebased whenever that branch is, with
`git rebase --onto <new head of the base> <old head of the base>`. Once its base merges, it is rebased onto the branch
that the base merged into, leaving out any merge commit it carries.

This is for a feature branch only. A release or hotfix branch is never rebased, since its tag would no longer be in the
history of `main`, and it refuses a force push from anyone.

## Merging

A pull request is merged with a merge commit (the method `merge`), whatever its base, never squashed or rebased. That
keeps the history of `main` semi-linear, and the rulesets allow no other method.

The ruleset of `main` holds for everyone. Repository admins bypass the ruleset `release and hotfix changes`, and an
agent often runs with an admin's token. GitHub may then merge a pull request into a release or hotfix branch that is
behind its base, has a failing check or has a thread left open. What the guide to opening a pull request requires
before a merge holds all the same.

## What is never an agent's

These steps are a maintainer's, and the Commands section of `AGENTS.md` says when each is taken. Where one comes up,
tell the user, and don't take it:

- creating a release or hotfix branch;
- pushing a `v*` tag, which publishes the release on PyPI and the accessnri conda channel;
- merging `main` into a release branch, which waits for its tag, or a release branch into a hotfix branch;
- committing to a hotfix branch directly;
- deleting a release or hotfix branch once it is merged back.

The pull request of a release or hotfix branch into `main` is the user's too: it merges only once the branch's tag is
pushed.
