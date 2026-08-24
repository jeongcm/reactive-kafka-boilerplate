# Task 1 Report: Spring Boot Bootstrap and External Configuration

## Status

`DONE_WITH_CONCERNS`

Task 1 is implemented. The required focused Spring Boot context test passes (one test, zero failures/errors) and initializes neither a Kafka broker connection nor a MySQL connection.

## Files Changed

- `build.gradle.kts`
  - Applied Spring Boot `4.1.0`, Spring dependency management `1.1.7`, and Kotlin JVM/Spring `2.4.0` plugins.
  - Added exactly the planned WebFlux, R2DBC, Jackson Kotlin, Kotlin reflection, Reactor Kafka `1.3.23`, Asyncer MySQL R2DBC runtime, Spring Boot test, Reactor Test, and MockK `1.14.0` dependencies.
  - Retained Java toolchain 21 and added the planned Kotlin compiler argument.
- `src/main/kotlin/Main.kt`
  - Replaced the sample program with `org.example.reactivekafka.ReactiveKafkaApplication` and `runApplication` entry point.
- `src/main/resources/application.yaml`
  - Added the planned environment-variable configuration and exact safe defaults for server, R2DBC MySQL, and Kafka producer settings.
- `src/test/kotlin/org/example/reactivekafka/ReactiveKafkaApplicationTest.kt`
  - Added the planned `@SpringBootTest` context-load test with isolated R2DBC and Kafka bootstrap properties.

## Commands Run and Results

1. `./gradlew test --tests org.example.reactivekafka.ReactiveKafkaApplicationTest`
   - Initial sandboxed run could not create Gradle's external cache lock (`Operation not permitted`); rerun with approved Gradle cache access.
   - Red phase result: failed during `:compileKotlin` because the original build declared Spring dependencies without managed versions and had no Spring Boot plugin. The failure listed unresolved dependencies such as `org.springframework.boot:spring-boot-starter-webflux:.`.

2. `./gradlew test --tests org.example.reactivekafka.ReactiveKafkaApplicationTest`
   - Result: `BUILD SUCCESSFUL`; focused test was up-to-date after the preceding full first green run.

3. `./gradlew test --rerun-tasks --tests org.example.reactivekafka.ReactiveKafkaApplicationTest`
   - Result: `BUILD SUCCESSFUL in 2s`; five actionable tasks executed.
   - JUnit XML: `tests="1"`, `skipped="0"`, `failures="0"`, `errors="0"` for `ReactiveKafkaApplicationTest.contextLoads()`.
   - Spring Boot 4.1.0 started the application context. Logs show R2DBC repository scanning only (zero repositories); no MySQL or Kafka connection was attempted.

4. `git rev-parse --is-inside-work-tree`
   - Result: failed with `fatal: not a git repository`; no repository was initialized and no commit was made, per task constraint.

## Deviations and Rulings Needed

No source or dependency-version deviation was made. The build matches the plan's prescribed dependency set and versions.

## Concerns

- Kotlin 2.4 reports that the plan-required `-Xannotation-default-target=param-property` compiler argument is redundant. It was retained because Task 1 specifies it verbatim.
- The test JVM emits a Mockito/Byte Buddy dynamic-agent warning and the JVM class-data-sharing warning. These are test-runtime warnings from the Spring Boot test stack, not test failures or external service connections. No change was made because Task 1 does not configure Mockito as a Java agent.

## Self-Review Findings

- Scope is limited to bootstrap, configuration, and its focused test; no domain, application ports/services, Kafka adapters, HTTP routes/handlers, or README were added.
- The application class is in the required root package and uses `runApplication`.
- All seven required environment variables use the exact planned safe defaults.
- The final fresh focused test passed with one executed test and zero failures/errors.
