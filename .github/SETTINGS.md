# Repository maintenance

## Pull requests

Keep `main` linear and squash-only. Require an up-to-date pull request,
resolved conversations and the GitHub Actions **verify** check. Do not
require another approver for solo maintenance. Block branch deletion and
force pushes. GitHub's [merge queue](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue)
requires organization ownership, so the workflow's `merge_group` trigger
is dormant on this personal repository.

Keep the default Actions token read-only, require full commit pins and
approve runs from external fork contributors. When introducing a new
external action, update the repository allowlist before merging.

Dependabot checks Go modules, Actions and Docker digests on Mondays.
Keep the Go toolchain in `go.mod` aligned with the Chainguard Go image.
The Docker build checks the actual compiler version. CodeQL covers Go
and Actions. Keep private reporting, secret scanning, push protection,
Dependabot alerts and security updates enabled.

## Container images

Run **CI** manually on the candidate commit on `main` before publishing.
The publish workflow checks ancestry but does not check previous CI results.

- To publish a development image, the owner can run **Publish image** on
  the current `main` branch. This updates the mutable `:main` tag.
- For a versioned image, the owner pushes a new `vMAJOR.MINOR.PATCH`
  tag on the reviewed commit. Check the target carefully before pushing.
  The `v*` ruleset blocks tag updates and deletion, including by the owner.
  A tag such as `v0.1.0` produces the image tag `:0.1.0`.

Both paths publish a Linux amd64 and arm64 image index to
`ghcr.io/0skillallluck/vcluster-victoriametrics` with an SBOM, provenance
and a GitHub artifact attestation. GHCR package visibility is independent
of repository visibility. Verify the package visibility after the first
publish before advertising anonymous pulls.
