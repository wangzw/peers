---
name: release
description: "How a peers release is made (the release change, make release-check, the annotated vX.Y.Z tag, and the Release and Site workflows). Use before preparing a release change, running make release-check, or creating or pushing a release tag."
---

# Releases

A release is an annotated tag `vX.Y.Z` on a commit of main. It is made in this order:

1. Prepare one change on main that adds a dated `## [X.Y.Z] - YYYY-MM-DD` section to `CHANGELOG.md`, sets `RELEASE_NOTES_VERSION` in the `Makefile` to `vX.Y.Z`, and brings `docs/site/content/` in line with that section: review every page, in English and Chinese, that the section's entries affect, because the website publishes this content as the release's documentation.
2. Merge that change into main and push it.
3. Fetch `origin`, check out the commit to tag with a clean working tree, and run `make release-check VERSION=vX.Y.Z`. It needs Hugo at `HUGO_VERSION`, lychee, and the full history with every tag.
4. Create the annotated tag `vX.Y.Z` on that commit and push the tag.
5. The Release workflow runs `make release-check` again and only then publishes the release with goreleaser. A failure stops it before anything is published, and the website keeps the previous release as its default.
6. After the Release workflow succeeds, the Site workflow deploys the website with the new release as its default.

A prerelease tag `vX.Y.Z-<suffix>` skips `make release-check`, is published as a prerelease and never appears on the website.

## make release-check

`make release-check VERSION=vX.Y.Z` checks that the commit at HEAD can be tagged as release `VERSION`: the version has that form and is higher than every `vX.Y.Z` tag, the commit is on `origin/main` and the working tree is clean, `CHANGELOG.md` has a dated section for the version that `scripts/release-notes` extracts, the Makefile's `RELEASE_NOTES_VERSION` names it, the reference-page tests pass, and `make site-check SITE_AS_RELEASE=$(VERSION)` passes. It reads `origin/main` as it is and does not fetch. It is not part of `make check`; the Releases section says when to run it, and the Release workflow runs it again before publishing.
