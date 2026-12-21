# Contributing

For sensitive reports, follow [SECURITY.md](SECURITY.md). Use synthetic data
in examples, tests and logs.

Open a focused pull request against `main`. Use a [Conventional Commits](https://www.conventionalcommits.org/)
title such as `fix(grafana): preserve platform admins`. The title becomes
the squash commit subject. Explain the behavior change, how you verified it
and any rollout steps. For access changes, cover both allowed and denied cases.

See [Build and test](README.md#build-and-test) for local checks. Only run
Grafana integration tests against a disposable instance.

## DCO sign-off

Read the [Developer Certificate of Origin 1.1](https://developercertificate.org/).
Sign off each commit you author to certify your right to contribute under
[Apache-2.0](LICENSE). The author name and email in your sign-off are public.
You can use your GitHub noreply address.

```sh
git commit -s -m "docs: explain workload credential rotation"
git log -1 --format=full
```

The required `verify` check compares each non-merge commit's author with its
`Signed-off-by` trailers. Dependabot's own commits on its PRs are exempt.
GitHub also asks for sign-off on web commits. A cryptographic signature
(`git commit -S`) is separate from the DCO trailer (`git commit -s`).

To correct your latest unpublished commit, use
`git commit --amend --no-edit --signoff`. Coordinate with collaborators
before rewriting published history. Only sign off your own contributions.
