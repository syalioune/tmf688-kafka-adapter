# Contributing

Thanks for helping. Bug reports, documentation fixes and pull requests are all welcome.

## Before you start

For anything larger than a small fix, open an issue first so the approach can be agreed on.
Report security problems privately, see [SECURITY.md](SECURITY.md).

## Build and test

You need JDK 25 and Docker with Compose. Maven comes with the wrapper.

```bash
./mvnw verify                                              # unit and Testcontainers tests (-DskipITs to skip)
node --test tmf688-adapter/src/test/js/oidc.test.mjs       # console sign-in (Node 22.7+)
docker compose -f deploy/docker-compose.yml up -d --build  # full local stack
deploy/smoke-test.sh                                       # end-to-end test (needs curl and jq)
docker compose -f deploy/docker-compose.yml down -v
```

After changing alert rules:

```bash
docker run --rm -v "$PWD/deploy/monitoring:/m:ro" -w /m --entrypoint promtool prom/prometheus:v3.16.0 test rules alerts-test.yml
```

To preview the documentation, in a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r docs/requirements.txt
mkdocs serve
```

CI runs these checks.

## Rules that are easy to break

- Filtering has two implementations: `EventFilter.matches` (GET /event) and the Connect SMT chain built by
  `AbstractHttpSinkConfigFactory` (hub delivery). Change both, and keep their semantics identical.
- `tmf688-connect-smt` runs inside the Connect worker: Java 17 and no runtime dependencies.
- The predicate class name and config keys are duplicated in the adapter. Rename them on both sides.
- A new Maven module must be added to both Dockerfiles.
- Anything stored by the adapter has a Kafka and a PostgreSQL implementation. Keep them equivalent.
- After changing the API, refresh `docs/specs/openapi.json` from `/v3/api-docs` of the compose stack
  started with `docker-compose.no-auth.yml` (`jq -S .`).
- After changing the API, update both collections in `collections/`: they hold the same requests.
- A new endpoint needs a rule in `SecurityConfiguration` and a line in `AuthorizationRulesTest`.

## Pull requests

- Keep one topic per pull request.
- Add a test that fails without your change.
- Update `docs/` (and the README if needed) and the `Unreleased` section of [CHANGELOG.md](CHANGELOG.md) when behaviour changes.
- By contributing you agree that your contribution is licensed under [Apache-2.0](LICENSE).

## Releases

Maintainers only. Versions follow [Semantic Versioning](https://semver.org/); release notes are the matching
section of [CHANGELOG.md](CHANGELOG.md).

```bash
scripts/release.sh 0.0.1            # from a clean, up-to-date main; 0.1.0-rc.1 for a pre-release
git push --atomic origin main v0.0.1
```

The script moves the `Unreleased` entries under the new version, sets the Maven version, commits, tags and starts
the next `SNAPSHOT`. It pushes nothing, so the result can be checked first.

The tag starts the [Release workflow](.github/workflows/release.yml). It runs all CI jobs, then publishes:

- the `tmf688-adapter` and `tmf688-connect` images (`linux/amd64`) to `ghcr.io/syalioune`, tagged with the version
  (and `latest`, except for a pre-release);
- a GitHub release with the two jars and their `SHA256SUMS`.

Packages are private when first pushed: make them public once in their settings.
