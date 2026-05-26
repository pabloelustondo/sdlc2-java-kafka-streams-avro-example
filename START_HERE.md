# Start Here

Use this file as the first checklist after unzipping the starter pack.

## 1. Copy or move the project folder

The zip contains one root folder:

```text
sdlc2-java-kafka-streams-avro-example/
```

Move that folder into your GitHub workspace.

## 2. Open in VS Code

```bash
cd sdlc2-java-kafka-streams-avro-example
code .
```

Recommended VS Code extensions are listed in:

```text
.vscode/extensions.json
```

## 3. Initialize Git

```bash
git init
git add .
git commit -m "chore: initialize SDLC2 Java Kafka Streams Avro project"
```

## 4. Read the handoff file

Before using ChatGPT or Copilot again, read:

```text
docs/sdlc2/04-planning/next-agent-handoff.md
```

That file contains the compressed project state for the next agent.

## 5. Implementation order

Recommended sequence:

```text
1. Confirm schemas compile with Maven Avro generation.
2. Implement topology builder.
3. Add TopologyTestDriver unit tests.
4. Add sample producer and output verifier.
5. Start local Kafka with Docker Compose.
6. Run an integration smoke test.
7. Complete validation and final report.
```

## 6. Do not commit private material

Do not commit:

```text
- recruiter emails
- personal identity documents
- unrelated resumes
- company-confidential implementation details
- private job negotiation information
```

The project should remain a neutral portfolio-style Java/Kafka example.
