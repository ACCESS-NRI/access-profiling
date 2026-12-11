---
name: git-workflow
description: The git workflow of access-profiling and access-config-utils (OneFlow, with one long-lived branch, main). Use when starting a branch, choosing the base of a pull request, signing commits, bringing a branch up to date with its base, taking in a commit someone else pushed to it, merging a pull request, or when a release branch, a hotfix branch or a tag comes up.
---

# The git workflow

This guide is shared, word for word, by access-profiling and access-config-utils, and so are the guides to opening and
reviewing a pull request ([`create-pr`](../create-pr/SKILL.md), [`review-pr`](../review-pr/SKILL.md)). A change to one
of them is made in both repositories. Where the two repositories differ, a guide names the one it means.

From release 1.0.0 on, both follow
[OneFlow](https://www.endoflineblog.com/oneflow-a-git-branching-model-and-workflow), in its variant with one long-lived
branch, `main`. `AGENTS.md` holds the rules. The contributing page of the developer guide
(`documentation/docs/pages/developer-guide/contributing.md`) gives people the commands. This guide says what an agent
does at each step. The guides to opening and reviewing a pull request leave all of it to this one.

## Branch and base

Work on a feature branch, or on the branch your harness names. Its name is free, except for the prefixes `release/`,
`hotfix/` and `merge-back-`. It starts from the tip of the branch its pull request goes into, its base:

- `main`, for a change to the next release;
- `release/<version>`, for a fix that a release being prepared needs;
- `hotfix/<version>`, for a fix to a published release, once that branch has been cut from the release's tag.

```bash
git fetch origin
git switch --no-track -c <branch> origin/<base>
```

`--no-track` keeps the branch from tracking its base, which `git switch` would otherwise set up, sending a bare
`git pull` to the base and making a bare `git push` refuse. Push the branch the first time with
`git push -u origin <branch>`, so that it tracks its own branch on GitHub, whoever started it. Never commit to a base
itself.

## Commits

Every base takes only signed commits. Sign each commit (`git commit -S`), unless `commit.gpgsign` already does. Before
you push a commit you rewrote, check that it is still signed: `git cat-file -p <sha> | grep -q ^gpgsig`. That shows
only that a signature is there. The rulesets take a signature that GitHub verifies, such as one made with a key on the
account, so check after the push that GitHub shows every commit of the pull request as verified.

## Bringing a branch up to date

The rulesets of `main` and of the release and hotfix branches require a pull request's branch to be up to date with its
base before it merges. `semi_linear_history.yml` fails a branch that contains a merge commit, unless it is a merge-back
branch (below). Bring the branch up to date by rebasing it onto its base. First take in any commit pushed to the
branch that you lack, such as a suggestion committed from the review, so that the rebase keeps it:

```bash
git fetch origin
git rebase -S origin/<branch>
git rebase -S origin/<base>
git push --force-with-lease --force-if-includes
```

A rebase makes new commits, so `-S` signs them unless `commit.gpgsign` already does. Never merge the base into the
branch, and never use the "Update branch" button, which adds a merge commit by default.

If a push is refused because the branch on GitHub holds a commit you lack, never force over it. Where the push held
new commits only, take the commit in with `git pull --rebase -S` and push again. Where it held a rebase, don't pull:
`git pull --rebase` would copy the base's new commits onto the branch, as commits of its own. Start again from the
branch on GitHub instead, and rebase it as above:

```bash
git fetch origin
git switch -C <branch> origin/<branch>
```

This drops the local commits that were never pushed, so push new commits before you bring the branch up to date.

A branch whose base is another pull request's branch is rebased whenever that branch is, with
`git rebase --onto <new head of the base> <old head of the base>`. Once its base merges, it is rebased onto the branch
that the base merged into, leaving out any merge commit it carries.

This is for a feature branch you pushed. On anyone else's, never rewrite history: ask its author. A release, hotfix or
merge-back branch is never rebased, since its tag would no longer be in the history of `main`. A release or hotfix
branch refuses a force push from anyone.

## Merging

A pull request is merged with a merge commit (the method `merge`), whatever its base, never squashed or rebased. That
keeps the history of `main` semi-linear, and the rulesets allow no other method. Nobody bypasses the rulesets that a
pull request has to pass, admins included.

## Merging a release or hotfix back

A release or hotfix is merged back once its tag is pushed, through a branch of its own, `merge-back-<version>`, cut
from the release or hotfix branch:

```bash
git fetch origin
git switch -c merge-back-<version> origin/<release or hotfix branch>
git push -u origin merge-back-<version>
```

Its pull request goes into `main`. For a hotfix while a release is being prepared, it goes into that release branch
instead. `semi_linear_history.yml` passes it only while it holds the tag its name gives, `v<version>`, and its base does
not hold that tag yet, so name it after the version of its tag. Unlike a feature branch, a merge-back branch is never
rebased. It is brought up to date by merging its base into it, signed (`git merge -S origin/<base>`) or with the "Update
branch" button, and any conflict is resolved in that merge. If a push of a merge-back branch is refused, take the commit
in with a merge (`git pull --no-rebase -S`), never with `--rebase`, which drops the merge and copies the base's commits
onto the branch. Nothing is merged into a release or hotfix branch itself but its fixes, through pull requests, and
`main` is never merged into a merge-back branch going into a release branch.

## What is never an agent's

These steps are a repository admin's, and `AGENTS.md` says when each is taken. Where one comes up, tell the user, and
don't take it:

- pushing a `v*` tag, which publishes the release on PyPI and the accessnri conda channel;
- deleting a release or hotfix branch once it is merged back.

Starting a release or a hotfix, by creating its branch, and merging one back are the user's decisions. Anyone with write
access can take them, so take them only when the user asks.
