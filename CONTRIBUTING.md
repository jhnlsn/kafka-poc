# Contributing

Use a branch and open a PR against `main`. Give it a conventional title such as `fix(producer): close the client on failure`. The optional scope can include letters, digits, dots, underscores, slashes and hyphens. Supported types are `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `ci`, `chore` and `revert`.

## Local checks

Use JDK 25, Maven 3.9+, a running Docker daemon with Compose, Bash, curl, jq, ShellCheck, actionlint and Gitleaks.

```bash
mvn -B -ntp clean verify
./scripts/audit-dependencies.sh
docker compose config --quiet
shellcheck scripts/*.sh test-quick.sh
actionlint
gitleaks git --redact --log-opts=HEAD
```

Maven treats compiler warnings as errors. Tests run their own Kafka containers. The audit sends resolved Maven package names and versions, including test dependencies, to OSV. CI also checks dependency changes and runs CodeQL for Java.

PRs squash into `main` after required checks pass. Only eligible same-repository PRs by the owner get automatic merge. Other contributors and Dependabot need a maintainer to merge.
