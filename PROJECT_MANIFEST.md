# Project Manifest

This manifest explains what is included in the starter pack and where each piece belongs.

## Root Files

| File | Purpose |
|---|---|
| `README.md` | Public-facing project overview |
| `START_HERE.md` | First-step checklist after unzip |
| `PROJECT_MANIFEST.md` | Inventory of included files |
| `.instructions.md` | AI/Copilot guidance for this repo |
| `pom.xml` | Maven starter with Kafka Streams, Avro, and test dependencies |
| `docker-compose.yml` | Local Kafka + Schema Registry runtime |
| `.gitignore` | Java/Maven/VS Code/Docker ignore rules |
| `.editorconfig` | Basic formatting consistency |
| `LICENSE` | MIT-style placeholder license |

## Main Implementation Areas

| Path | Purpose |
|---|---|
| `src/main/avro/` | Avro schemas used for Java class generation |
| `src/main/resources/application.properties` | Topic and runtime defaults |
| `src/main/java/` | Placeholder for Java implementation |
| `src/test/resources/sample-data/` | Test fixtures copied from assignment sample data |
| `src/test/resources/expected-output/` | Full expected fixtures derived from sample data |

## Documentation Areas

| Path | Purpose |
|---|---|
| `docs/architecture.md` | High-level design and topology |
| `docs/test-strategy.md` | Unit and integration test strategy |
| `docs/runbook.md` | Local runtime instructions |
| `docs/final-report.md` | Draft final explanation for reviewer |
| `docs/sdlc2/` | SDLC2 12-step evidence trail |

## Scripts

| Script | Purpose |
|---|---|
| `scripts/create-topics.sh` | Create required Kafka topics locally |
| `scripts/list-topics.sh` | List Kafka topics |
| `scripts/consume-output-topics.sh` | Inspect output topics |
| `scripts/reset-local-kafka.sh` | Reset local Docker runtime |

## Included Assignment Assets

| Path | Purpose |
|---|---|
| `schemas/` | Original schema copies for reference |
| `sample-data/` | Original sample JSON files |
| `expected-output/` | Expanded expected outputs for complete tests |
| `docs/sdlc2/01-context/original-assignment-readme.md` | Assignment README captured as context |

## Not Included

This package intentionally does not include the unrelated resume file that appeared in the earlier context.
