# Changeset & Release Notes Directory

This directory stores versioned release changelogs for FyroDB.

## How Releases Work

After a pull request is merged into `main`, `.github/workflows/tag-release.yml` waits until CI, the Docker E2E test and the Verus proofs have passed for that commit. If the version in `Cargo.toml` has a changeset here and no tag yet, it pushes the tag `vX.Y.Z` and starts the release. A merge without a new version releases nothing.

For a new version tag, made this way or pushed by hand:

1. The **Release Workflow** (`.github/workflows/release.yml`) activates.
2. It parses the version from the tag (e.g., `v0.4.0` -> `0.4.0`).
3. It looks **only** for the matching changeset file in this directory:
   - `<version>-changeset.md` (e.g., `0.4.0-changeset.md`)
   - `<version>-charset.md`
   - `v<version>-changeset.md` (e.g., `v0.4.0-changeset.md`)
   - `<version>.md`
4. The workflow extracts **only that version's release notes** from the file and publishes the official GitHub Release with that content. Nothing else from older or unreleased changelogs is included.

## Preparing a New Release

To prepare release notes for version `X.Y.Z`:

1. Create a file named `.changeset/X.Y.Z-changeset.md` (e.g. `.changeset/0.4.1-changeset.md`).
2. Write the changelog specifically for version `X.Y.Z` in Markdown format:
   ```markdown
   # FyroDB X.Y.Z

   ### Added
   - Description of new features...

   ### Fixed
   - Description of bug fixes...

   ### Optimized
   - Description of performance improvements...
   ```
3. Commit this file to the repository.
4. Set the same version in `Cargo.toml` and merge into `main`. Once all tests have passed, GitHub Actions tags `vX.Y.Z` and publishes the release with these exact notes.
