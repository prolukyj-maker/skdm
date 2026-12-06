# Repository maintenance

Clone the repository or update your existing working copy with Git. Keep a clean working tree and review changes before committing. Do not overwrite local modifications or rewrite published tags.

```sh
git status
git pull --ff-only
git switch -c docs-update
# Make changes, inspect git diff and run relevant tests.
```

Use feature branches and pull requests for review. The initial tag `v0.1.0-alpha.1` is an experimental source snapshot, not a validated stable release. Keep license notices and attribution, and review source provenance before redistributing. Never commit session data, tokens or account credentials. See [Security](../SECURITY.md) and [Contributing](../CONTRIBUTING.md).
