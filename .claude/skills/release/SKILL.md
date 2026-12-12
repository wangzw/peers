---
name: release
description: "How a peers release is made (the release change, make release-check, the annotated vX.Y.Z tag, and the Release and Site workflows). Use before preparing a release change, running make release-check, or creating or pushing a release tag."
---

# Releases

Before the first release that publishes the Python SDK, the repository owner sets up the PyPI pending publisher (project `peers-sdk`, owner `wangzw`, repository `peers`, workflow `release.yml`, environment `pypi`) and the `pypi` environment with its required reviewers.

A release is an annotated tag `vX.Y.Z` on a commit of main. It is made in this order:

1. Prepare one change on main that adds a dated `## [X.Y.Z] - YYYY-MM-DD` section to `CHANGELOG.md`, sets `RELEASE_NOTES_VERSION` in the `Makefile` to `vX.Y.Z`, and brings `docs/site/content/` in line with that section: review every page, in English and Chinese, that the section's entries affect, because the website publishes this content as the release's documentation. The SDK version is never edited by hand: the source tree keeps the placeholder, and the Release workflow writes the tag's version through `make sdk-version`.
2. Merge that change into main and push it.
3. Fetch `origin`, check out the commit to tag with a clean working tree, and run `make release-check VERSION=vX.Y.Z`. It needs Hugo at `HUGO_VERSION`, lychee, and the full history with every tag.
4. Create the annotated tag `vX.Y.Z` on that commit and push the tag.
5. The Release workflow runs on the pushed tag. On a release tag it runs `release-check`, then `sdk-python-build`, then `sdk-verify` on Linux and macOS, then `goreleaser`, which creates the GitHub release as a draft, then `publish-pypi`, which waits for approval in the `pypi` environment, and last `publish-release`, which turns the draft into a published release. A failure stops the run at that job before anything later in the order runs, and the draft is published only after every upload job succeeded.
6. If `publish-pypi` fails, rerun the run's failed jobs with "Re-run failed jobs". The upload skips a version that is already on the index, so a rerun is safe, and because the release stays a draft, the website keeps the previous release as its default until the whole run succeeds.
7. After the Release workflow succeeds, the Site workflow deploys the website with the new release as its default.

A prerelease tag `vX.Y.Z-<suffix>` skips `make release-check` and `publish-pypi`, builds no SDK, and runs `goreleaser` and `publish-release`: its GitHub release is created as a draft and published as a prerelease with no registry upload. It never appears on the website.

## make release-check

`make release-check VERSION=vX.Y.Z` checks that the commit at HEAD can be tagged as release `VERSION`: the version has that form and is higher than every `vX.Y.Z` tag, the commit is on `origin/main` and the working tree is clean, `CHANGELOG.md` has a dated section for the version that `scripts/release-notes` extracts, the Makefile's `RELEASE_NOTES_VERSION` names it, every SDK version file holds its placeholder (`sdk/python/src/peers/_version.py` holds `0.0.0.dev0`), the reference-page tests pass, and `make site-check SITE_AS_RELEASE=$(VERSION)` passes. It reads `origin/main` as it is and does not fetch. It is not part of `make check`; the Releases section says when to run it, and the Release workflow runs it again before publishing.
