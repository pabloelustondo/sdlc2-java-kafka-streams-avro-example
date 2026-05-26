# Repository Structure Plan — SDLC2 Java Kafka Streams Avro Example

**Target location in repo:** `docs/sdlc2/04-planning/repository-structure-plan.md`  
**Public repository name:** `sdlc2-java-kafka-streams-avro-example`  
**Status:** Planning baseline before code implementation

---

## 1. Structural Decision

Use a hybrid structure:

```text
Root = normal Java Kafka project
Docs = human-readable project documentation
Docs/SDLC2 = SDLC2 methodology and evidence trail
Scripts = executable helper scripts
```

Do not put the 12 SDLC2 folders at the repository root. A reviewer should immediately see a normal Java/Maven project. The SDLC2 lifecycle should be available, but slightly deeper under `docs/sdlc2/`.

---

## 2. Recommended Top-Level Repository Layout

```text
sdlc2-java-kafka-streams-avro-example/
  README.md
  pom.xml
  docker-compose.yml
  .gitignore
  LICENSE

  .github/
    workflows/
      ci.yml

  .vscode/
    settings.json
    launch.json

  src/
    main/
      java/
        com/pabloelustondo/sdlc2/kafka/streams/
          BankingStreamsApplication.java
          topology/
            BankingTopology.java
          mapper/
            EnrichmentMapper.java
          producer/
            SampleDataProducer.java
          consumer/
            OutputVerifierConsumer.java
          config/
            KafkaConfig.java
      avro/
        CUSTOMER.avsc
        ACCOUNT.avsc
        BALANCE.avsc
        ENRICHED_ACCOUNT_BALANCE.avsc
        ENRICHED_CUSTOMER_ACCOUNT.avsc
      resources/
        application.properties

    test/
      java/
        com/pabloelustondo/sdlc2/kafka/streams/
          topology/
            BankingTopologyTest.java
          integration/
            BankingStreamsIntegrationTest.java
      resources/
        sample-data/
          customers.json
          accounts.json
          balances.json
          account.balance.enriched.json
          customer.account.enriched.json

  scripts/
    create-topics.sh
    produce-sample-data.sh
    consume-output-topics.sh
    reset-local-kafka.sh

  docs/
    architecture.md
    runbook.md
    test-strategy.md
    final-report.md

    sdlc2/
      README.md
      01-context/
        assignment-context.md
        prior-metadata-ingestion-experience.md
      02-intent/
        business-intent.md
        success-criteria.md
      03-benchmark/
        sample-data-analysis.md
        expected-output-analysis.md
        test-matrix.md
      04-planning/
        repository-structure-plan.md
        implementation-plan.md
        risks-and-assumptions.md
      05-specs/
        functional-spec.md
        technical-spec.md
        kafka-topic-contracts.md
        avro-contracts.md
        topology-design.md
      06-vibepoc/
        avro-poc-notes.md
        ktable-join-poc-notes.md
        one-to-many-aggregation-poc-notes.md
      07-buildtest/
        build-notes.md
        topology-test-driver-notes.md
        unit-test-strategy.md
      08-validate/
        validation-report.md
        expected-vs-actual.md
      09-runtime/
        local-runtime-notes.md
        docker-compose-notes.md
        kafka-command-reference.md
      10-observability/
        logging-strategy.md
        topic-inspection.md
        consumer-lag-notes.md
      11-learning/
        kafka-streams-learning-notes.md
        avro-learning-notes.md
        lessons-learned.md
      12-aitools/
        copilot-prompts.md
        chatgpt-prompts.md
        ai-assisted-development-log.md
```

---

## 3. What Belongs Where

| Artifact | Location | Reason |
|---|---|---|
| Java Kafka Streams topology | `src/main/java` | Standard Java application code |
| Avro schemas used by Maven | `src/main/avro` | Standard Avro code generation location |
| Runtime properties | `src/main/resources` | Standard Java resource path |
| Unit tests | `src/test/java` | Standard Maven/JUnit layout |
| JSON fixtures for tests | `src/test/resources/sample-data` | Tests can load fixtures directly |
| Docker Compose | root `docker-compose.yml` | Easy local runtime startup |
| Shell scripts | `scripts/` | Executable operational commands |
| Architecture docs | `docs/` | Public project documentation |
| SDLC2 methodology docs | `docs/sdlc2/` | Evidence trail without distracting from code |

---

## 4. Why SDLC2 Goes Under `docs/sdlc2/`

The project should have two audiences:

```text
Technical reviewer:
  README.md -> src/ -> tests -> docker-compose.yml

Project owner / SDLC2 reviewer / future agent:
  docs/sdlc2/01-context -> ... -> docs/sdlc2/12-aitools
```

Putting SDLC2 at the root makes the repository look like a methodology repo first and a Java project second. For this assignment, the implementation should be visually dominant.

The SDLC2 documentation still remains complete, just organized under documentation.

---

## 5. Code Should Not Live Inside SDLC2 Folders

Avoid placing real implementation code here:

```text
docs/sdlc2/06-vibepoc/
docs/sdlc2/07-buildtest/
docs/sdlc2/09-runtime/
```

Those folders should contain notes, decisions, plans, and validation reports.

Real code belongs here:

```text
src/main/java
src/test/java
src/main/avro
scripts
```

This keeps the repository compatible with normal Java tooling, Maven, GitHub Actions, and IDE expectations.

---

## 6. Scripts Should Live Outside SDLC2

Runtime scripts should live under `scripts/`:

```text
scripts/create-topics.sh
scripts/produce-sample-data.sh
scripts/consume-output-topics.sh
scripts/reset-local-kafka.sh
```

The SDLC2 runtime folder should document how those scripts are used:

```text
docs/sdlc2/09-runtime/local-runtime-notes.md
docs/sdlc2/09-runtime/kafka-command-reference.md
```

---

## 7. Root README Focus

The root `README.md` should be concise and implementation-focused.

Suggested opening:

```md
# SDLC2 Java Kafka Streams Avro Example

This project implements a Kafka Streams solution for a financial-services event-processing use case. The application consumes Customer, Account, and Balance events, maintains stateful views, and produces enriched output topics for downstream systems.

The solution demonstrates:

- Avro-based event contracts
- Kafka producers and consumers
- Kafka Streams KTable joins
- One-to-many Customer-to-Accounts aggregation
- Topology unit testing
- Local Kafka integration testing
```

The root README should link to the deeper SDLC2 material:

```md
For the SDLC2 evidence trail, see [`docs/sdlc2`](docs/sdlc2/README.md).
```

---

## 8. Public Naming Rules

Use public-safe names:

```text
sdlc2-java-kafka-streams-avro-example
Customer, Account, and Balance Aggregation
BankingStreamsApplication
BankingTopology
```

Avoid opportunity-specific names:

```text
job_lead_java_kafka_bmo_streams_assignment
EY
BMO
Brunel
recruiter-specific details
candidate-submission details
```

Internal/private notes can use job-specific names outside the public repository.

---

## 9. Recommended Initial Commits

Use deliberate commit history:

```bash
git init

git add README.md .gitignore LICENSE
git commit -m "docs: initialize Java Kafka Streams Avro example"

git add docs/sdlc2
git commit -m "docs: add SDLC2 context and planning baseline"

git add src/main/avro src/test/resources/sample-data
git commit -m "chore: add Avro schemas and sample data fixtures"

git add pom.xml
git commit -m "build: configure Maven project with Kafka Streams and Avro"

git add src/main/java
git commit -m "feat: implement Kafka Streams enrichment topology"

git add src/test/java
git commit -m "test: add topology unit tests for enrichment logic"

git add docker-compose.yml scripts docs/runbook.md
git commit -m "infra: add local Kafka runtime and runbook"
```

---

## 10. VS Code Development Notes

Recommended local tools:

```text
VS Code
GitHub Copilot extension
Java Extension Pack
JDK 17 or 21
Maven
Docker Desktop
Git
jq
```

Recommended VS Code behavior:

- Open the repository root, not an inner folder.
- Keep generated Avro classes out of source control unless there is a deliberate reason to commit them.
- Use Maven lifecycle tasks for build/test rather than IDE-only flows.
- Use GitHub Copilot for boilerplate, but keep topology design manually controlled.

---

## 11. Immediate Next Step

After creating the repository skeleton:

1. Copy schemas to `src/main/avro`.
2. Copy sample JSON files to `src/test/resources/sample-data`.
3. Create `pom.xml` with Kafka Streams, Avro plugin, JUnit, and test utilities.
4. Write the first topology unit test for Account + Balance enrichment.
5. Implement only enough topology to make that test pass.

Start with tests because the sample data already defines the expected behavior.
