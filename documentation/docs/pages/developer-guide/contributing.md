# Contributing

Contributions are welcome, as issues and pull requests on
[GitHub](https://github.com/ACCESS-NRI/access-profiling). For a significant change, we recommend discussing it in
an issue before opening a pull request.

## Development installation

Work in a virtual environment, with the package installed in editable mode together with its development and test
dependencies:

```bash
git clone https://github.com/ACCESS-NRI/access-profiling.git
cd access-profiling
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[devel,test]"
pre-commit install
```

## Tests and code style

Run the tests with:

```bash
pytest
```

The tests cover every line of the package, and we ask that pull requests keep it that way. pytest shows the
coverage in the terminal, and also writes it to `htmlcov/`.

The code is checked and formatted with [ruff](https://docs.astral.sh/ruff/), with lines of up to 120 characters,
through the pre-commit hooks. `pre-commit install` runs them on every commit, and you can run them on everything
with:

```bash
pre-commit run --all-files
```

## Docstrings

The [API reference](../api/index.md) is generated from the docstrings by
[mkdocstrings](https://mkdocstrings.github.io/). The documentation is built in strict mode, which means that the
build fails if a docstring cannot be read. The docstrings follow the Google style, with a few things to keep in
mind:

- Each section, such as `Args:`, `Returns:` or `Raises:`, is preceded by a blank line, or it is shown as plain text.
- An argument is written `name (type): description`, with the names the function actually takes, and a return
  value `type: description`.
- A description that runs onto several lines is indented one level more than its first line.
- The markup is Markdown, not reStructuredText: backticks for code, and fenced blocks for examples and for samples
  of the logs a parser reads.
- A public constant, such as a preset, has a docstring on the line after it. Without one it does not appear in the
  reference.

## Documentation

The documentation is built with [Material for MkDocs](https://squidfunk.github.io/mkdocs-material/) from the
ACCESS-NRI documentation template, [documentation-infra](https://github.com/ACCESS-NRI/documentation-infra), and is
published on Read the Docs, which `.readthedocs.yaml` configures. Everything else is in `documentation/`:

- `mkdocs.yml`, the configuration, including the navigation;
- `docs/pages/`, the pages, one Markdown file each;
- `docs/assets/figures/`, the figures, drawn by `scripts/generate_figures.py`;
- `requirements.txt`, the packages the build needs.

To preview the site while you edit it, install the requirements in a separate environment and serve it:

```bash
pip install -r documentation/requirements.txt
mkdocs serve -f documentation/mkdocs.yml
```

The continuous integration builds the site with warnings treated as errors. To check that before pushing, run the
same build:

```bash
READTHEDOCS_CANONICAL_URL=https://access-profiling.readthedocs.io/latest/ mkdocs build --strict -f documentation/mkdocs.yml
```

The variable is normally set by Read the Docs, and the build does not run without it. Note that the dates at the
foot of each page come from the git history. A page that has not been committed therefore causes a warning in the
strict build.

The figures of [Scaling studies](../user-guide/scaling-studies.md),
[Best layout for a budget](../user-guide/best-layout.md) and
[Configuration choices](../user-guide/configuration-choices.md) are made from synthetic data, with the plotting
functions of the package. If you change those functions, make the figures again:

```bash
python documentation/scripts/generate_figures.py
```

Read the Docs builds a preview of the site for every pull request, and a link to it is added to the pull request's
description. The `Check links` workflow checks the links of the preview.

## Branches

From release 1.0.0 on, the project follows
[OneFlow](https://www.endoflineblog.com/oneflow-a-git-branching-model-and-workflow), a git workflow with one long-lived
branch, `main`. Every other branch lasts only as long as the work it holds, and is then merged back and deleted. There
are four kinds of them:

- A feature branch holds one change, such as a new feature, a bug fix or an improvement to the documentation. It
  starts from `main`, and is merged back into `main` through a pull request. Its name is free, except that the prefixes
  `release/`, `hotfix/` and `merge-back-` are reserved for the other three kinds.
- A release branch prepares a release, and is named after its version, such as `release/1.0.0`. It starts from the
  commit of `main` that the release is made from.
- A hotfix branch fixes a release that is already published, and is named after the version it makes, such as
  `hotfix/1.0.1`. It starts from the tag of the release it fixes.
- A merge-back branch merges a published release or hotfix back, and is named after its version, such as
  `merge-back-1.0.0`. It starts from the release or hotfix branch once its tag is pushed, as [Releases](#releases)
  describes.

New features keep being merged into `main` while a release is prepared. A pull request with a fix that the release
needs is therefore opened against its release branch, rather than against `main`. The fix reaches `main` when the
release branch is merged back.

## Pull requests

The history of `main` is semi-linear, apart from the merge-back branches, as [Releases](#releases) describes.
This means that each pull request is merged with a merge commit of its own, but its branch is rebased onto the tip of
`main` first and holds no merge commit itself. GitHub merges a pull request only once its branch is up to date with
`main`. The `Enforce Semi-Linear History` workflow also fails a pull request whose branch contains a merge commit.

To bring your branch up to date, rebase it onto `main` and push it again:

```bash
git fetch origin
git rebase -S origin/main
git push --force-with-lease --force-if-includes
```

`main` takes only signed commits, and a rebase makes new ones: `-S` signs them, unless `commit.gpgsign` already does.
`--force-if-includes`, from git 2.30, refuses the push when the branch on GitHub holds a commit that yours never
included, such as a suggestion committed during the review, rather than overwriting it. A pull request into a release
branch is brought up to date in the same way, with the release branch in place of `main`.

Don't use the "Update branch" button of the pull request to merge `main` into a feature branch. By default it adds a
merge commit, which the workflow refuses.

## Releases

A release is published by pushing a tag that starts with `v`, such as `v1.0.0`. The `CD` workflow then publishes the
package on [PyPI](https://pypi.org/project/access-profiling/) and on the [accessnri conda
channel](https://anaconda.org/accessnri/access-profiling), and Read the Docs builds the documentation of the new
version. The version of the package is read from the tag by [setuptools-scm](https://setuptools-scm.readthedocs.io/), so
no commit sets it.

The version follows [Semantic Versioning](https://semver.org/) from release 1.0.0 on. It is written with all three of
its numbers, MAJOR.MINOR.MICRO, even where the last is 0: the tag is `v1.0.0`, never `v1.0` as `v0.3` was. A release
that breaks code using the public API raises MAJOR. One that adds to the public API raises MINOR, and one that only
fixes bugs, as a hotfix does, raises MICRO. Code that subclasses a documented class uses the public API too. A new
abstract member, or a changed signature of one that a subclass implements, therefore raises MAJOR. A release that stops
a study made with an earlier release of the same MAJOR from opening, or makes generation stop recognising its
experiments, raises MAJOR too. Renaming a preset's `name`, which the study file records, is one.

The public API is the names that the [API reference](../api/index.md) documents, imported as [What to import from
where](../api/index.md#what-to-import-from-where) says. The names that `access.profiling` exports are imported from it.
The presets of the ACCESS models and their control sources are imported from their model modules. Every other documented
name is imported from the module that defines it. A name that starts with a single `_` is not part of the public API,
and can change in any release. This holds even for the members that the [Contracts](index.md#contracts) table lists for
a new manager to implement, such as `_create_experiments`. The `_metrics` of a parser, which [Adding a
parser](adding-a-parser.md) has you set, is the exception: it is part of the public API. The public API also includes
one command, `python -m access.profiling guide`, which prints the guide to writing a study notebook. The text of the
guide is not part of it, since the guide changes with the package it describes.

From release 1.0.0 on, every release is prepared on a release branch. The releases up to 0.3 were tagged on `main`
directly. Before you start a release, check that the last weekly run of the `Conda build` workflow on `main` passed.
GitHub tells only the person who last changed the workflow's schedule when that run fails. Otherwise, a failure shows
first at the push of the release branch, where it holds back the tag. Anyone with write access to the repository can
create a release branch. To start a release, create its branch from `main`, or from an earlier commit of `main`, and
push it:

```bash
git fetch origin
git switch -c release/1.0.0 origin/main
git push -u origin release/1.0.0
```

The fixes that the release needs are then merged into the release branch through pull requests, as [Branches](#branches)
describes. Nobody can push to a release branch directly, as [Rulesets](#rulesets) describes. The `CI` workflow runs at
every push to a release or hotfix branch, and for every pull request into one, as it does for `main`. For a push, GitHub
reads these triggers from the pushed commit. A branch that starts from a commit made before they were added, such as
`v0.3`, is therefore tested only through its pull requests. The `Conda build` workflow, which lints and builds the conda
recipe, runs at every push to a release or hotfix branch too, and for every pull request into one. Otherwise, it builds
the recipe only for a pull request into `main` that changes `conda/`, `pyproject.toml`, `setup.py`, `LICENSE`,
`MANIFEST.in` or the workflow, once a week on `main`, and when it is run by hand. It also builds the recipe where the
`Recipe changed` job, which looks for these files, fails.

Once the release is ready, and the `CI` and `Conda build` workflows pass on the tip of the release branch, tag the
commit they passed on with the version. Then push the tag to publish the release. Only a repository admin can push it,
as [Rulesets](#rulesets) describes. In this example, replace `<commit>` with the hash of that commit:

```bash
git fetch origin
git tag v1.0.0 <commit>
git push origin v1.0.0
```

Publishing a release on GitHub, with a new tag whose target is that commit, does the same.

Then merge the release back into `main`. Don't open a pull request from the release branch itself. Bringing it up to
date with `main`, or resolving a conflict with it, would add commits to the release branch after its tag. Instead,
create a merge-back branch from the release branch, and push it:

```bash
git fetch origin
git switch -c merge-back-1.0.0 origin/release/1.0.0
git push -u origin merge-back-1.0.0
```

Then open a pull request from the merge-back branch into `main`. The pull request is merged with a merge commit, and
the merge-back branch is never rebased. This keeps the tagged commit in the history of `main`. Otherwise,
setuptools-scm would work out the version of the later commits of `main` from an earlier tag. The merge-back branch
holds the merge commits of the fixes merged into the release branch. The `Enforce Semi-Linear History` workflow
therefore passes a pull request from a branch of this repository that merges a release's tag back without checking it.
That is a branch whose name gives the version of a tag it holds, such as `merge-back-1.0.0` holding `v1.0.0`, and whose
base does not hold that tag yet.

GitHub merges the pull request only once the merge-back branch is up to date with `main`, which it stops being as soon
as a feature is merged into `main`. Bring it up to date by merging `main` into it, and resolve any conflict in that
merge. You can use the "Update branch" button of the pull request, with its default of a merge commit, or a signed
merge, `git merge -S origin/main`, on the merge-back branch. `main` is never merged into the release branch itself.

Once the pull request is merged, a repository admin deletes the release branch. A release branch that holds no commit of
its own has nothing to merge back, since its tag is already on a commit of `main`: it is only deleted.

### Hotfixes

Anyone with write access can create a hotfix branch too. To fix a published release, create one from its tag, and
push it:

```bash
git fetch origin --tags
git switch -c hotfix/1.0.1 v1.0.0
git push -u origin hotfix/1.0.1
```

The fix is merged into the hotfix branch through a pull request, as a fix for a release is, and is reviewed there.
Once the `CI` and `Conda build` workflows pass on the tip of the hotfix branch, tag that commit with the new version,
`v1.0.1`, and push the tag, as for a release. The hotfix is then merged back into `main` through a merge-back branch
created from the hotfix branch, such as `merge-back-1.0.1`, as a release is. A repository admin then deletes the hotfix
branch.

Where a release branch is being prepared at that time, the hotfix is merged back into the release branch instead, so
that the coming release includes the fix too. The fix reaches `main` when the release is merged back. Open the pull
request of the merge-back branch against the release branch. GitHub merges it only once the merge-back branch is up to
date with the release branch, so merge the release branch into the merge-back branch first, never into the hotfix
branch. Never merge `main` into the merge-back branch then, since that would put unreleased features into the release.

### Rulesets

A ruleset is a set of rules that GitHub enforces on the branches or tags whose names match it. The people a ruleset
lists can bypass it, which means that its rules don't apply to them. Besides the ruleset of `main`, five rulesets in the
settings of the repository protect the release and hotfix branches and the tags of the releases:

- **release and hotfix history**: nobody can force-push a release or hotfix branch, which would drop a tagged commit
  from its history, and the branch takes only signed commits.
- **release and hotfix changes**: a release or hotfix branch changes only through a pull request, merged with a merge
  commit. The pull request merges only once its branch is up to date, every review thread is resolved, and it has passed
  the checks that `main` requires and the `Conda Build` job. These checks are copied by hand from the ruleset of `main`,
  so a check added to, renamed in or removed from the workflows is changed in both rulesets. Nothing restricts creating
  a branch: the ruleset has no "Restrict creations" rule, and "Do not require status checks on creation" is ticked,
  since two of its checks, `check-semi-linear` and `check-links / check-build-status`, come only from pull requests.
  Anyone with write access can therefore create a release or hotfix branch.
- **release and hotfix deletion**: only a repository admin can delete a release or hotfix branch.
- **release tags**: nobody can move or delete a tag that starts with `v`. To remove one pushed by mistake, an admin
  first sets the enforcement of this ruleset to Disabled, which turns its rules off. PyPI never takes the same version
  twice, so the version of such a tag cannot be published again anyway.
- **release tag creation**: only a repository admin can create a tag that starts with `v`, and so publish a release.

Repository admins can bypass the third and the fifth, so pushing a tag and deleting a branch merged back are theirs.
Nobody can bypass the other three. Every other change to a release or hotfix branch goes through a pull request, an
admin's included.
