<!--
Fill in each section and delete these comments. Keep it short: say what changed and why, not how the diff reads.
AI agents: follow AGENTS.md, and report only what you actually ran. A check you skipped is unticked and says why.
-->

## Summary

<!-- What this changes and why, in a few sentences. Link the issue it closes, if any: "Closes #123". -->

## Changes

<!-- One bullet per change a reviewer should know about: behaviour, public names, record or study file formats. -->

-

## Checks

<!-- Tick what you ran and passed. For one you did not run, or that failed, leave it unticked and say why. -->

- [ ] `python -m pytest`: the tests pass, and the files changed keep 100% line coverage
- [ ] `pre-commit run --all-files`
- [ ] The docstrings and pages that describe the changed behaviour are updated, or none do
- [ ] The strict documentation build passes, or no page or docstring changed
- [ ] `python documentation/scripts/generate_figures.py` has redrawn the figures, or no plotting function changed
- [ ] The branch is rebased onto its base, `main` or the release or hotfix branch it fixes, with no merge commit in it,
  or it is the merge-back branch of a release or hotfix, which is never rebased

## Notes for reviewers

<!-- Optional: open questions, tradeoffs, assumptions made, follow-ups left out, or "None". -->
