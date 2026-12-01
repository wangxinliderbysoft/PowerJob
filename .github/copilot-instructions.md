# Repository guide

PowerJob is a distributed job-scheduling and execution framework. The root Maven
reactor targets Java 25 and Spring Boot 4.1.2; the worker starter is not
compatible with Spring Boot 2 or 3. See [README.md](../README.md) for release,
database, and deployment compatibility details.

## Build and test

Use JDK 25 and Maven Daemon (`mvnd`) 1.0.3. The repository's local verification
command is:

```bash
bash .github/scripts/verify-java21.sh
```

It runs `clean verify` for the reactor with a curated set of local-only tests.
Do not run unrestricted `mvnd test` or `mvnd verify`: some legacy tests connect
to shared databases, object stores, or public HTTP services.

Run one test class by selecting its Maven module and Surefire test name. For
example:

```bash
mvnd -B -Pdev -pl powerjob-common test -Dtest=JsonUtilsTest
```

For tests outside the selected module, add `-am` and
`-Dsurefire.failIfNoSpecifiedTests=false` so upstream reactor modules without
that test are allowed. The CI-only `PersistenceMigrationIT` also requires
disposable loopback MySQL and PostgreSQL databases; see
`workflows/maven_build.yml` before running it. No separate lint task is
configured in the Maven build.

## Architecture

- `powerjob-common` contains shared data types, JSON and serialization helpers,
  and utilities used across the client, server, and worker.
- `powerjob-remote/powerjob-remote-framework` defines the remote communication
  contract. Its HTTP, AKKA, and MU implementation modules provide alternative
  transports used by both server and worker.
- `powerjob-worker` implements worker execution. `powerjob-worker-spring-boot-starter`
  integrates it with Spring Boot applications, while `powerjob-worker-agent`
  packages a standalone worker. `powerjob-worker-samples` and
  `powerjob-official-processors` contain usage examples and built-in processors.
- `powerjob-server` is a Maven sub-reactor: `powerjob-server-core` composes
  server behavior with the persistence, remote, extension, common, monitor,
  and auth modules; `powerjob-server-starter` is the runnable application.
- `powerjob-client` is the Java client API for communicating with the server.

Changes to shared models or the remote contract can affect both server and
worker, as well as each transport implementation. Check the consuming modules
and their tests when changing those boundaries.

## Compatibility conventions

- Treat serialized data and transport messages as compatibility contracts.
  Java 8-era serialized fixtures are kept under
  `powerjob-common/src/test/resources/serialization/java8`; preserve historical
  JSON/DAG/context formats and keep the transport compatibility tests relevant
  to a change.
- Use `JsonUtils` for JSON conversion. The project uses Jackson 3 (`tools.jackson`);
  generic `JsonUtils` type references use `tools.jackson.core.type.TypeReference`.
  Preserve existing JSON field names, null/date behavior, enum names, and string
  instance IDs unless a breaking change is explicitly intended.
- Keep server persistence changes aligned with the supported database dialects
  and the schema compatibility requirements documented in `README.md`. The
  migration integration test validates frozen legacy schemas rather than
  applying automatic schema updates.
