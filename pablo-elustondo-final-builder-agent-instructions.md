# Pablo Elustondo — Final Builder Agent Instructions

**Purpose:** final delivery guidance for the Java Kafka Streams Avro assignment repository.

**Repository:** `pabloelustondo/sdlc2-java-kafka-streams-avro-example`  
**Current working objective:** make `main` the clean final submission branch, with the Sprint 2 Customer + Accounts implementation merged, local tests validated, README status corrected, and submission wording ready.

---

## 0. Context

This assignment evaluates a Java/Kafka Streams solution using:

- Kafka producers / consumers
- Kafka Streams applications
- Avro-encoded events
- stream-table joins
- one-to-many relationships
- financial-services Customer, Account, and Balance domain data

The required derived output topics are:

```text
account.balance.enriched
customer.account.enriched
```

Current implementation status:

```text
main:
  Already has Account + Balance vertical slice baseline.

dev:
  Has Sprint 2 implementation:
    b4a19a5 feat: implement sprint2 customer account aggregation
    0131fd6 docs: add sprint2 planning and handoff notes
```

Final submission should avoid branch confusion. The target is:

```text
main contains both Part 1 and Part 2.
```

---

## 1. High-Level Goal

Perform the final delivery steps only.

Do not start new features.  
Do not expand SDLC2 documentation.  
Do not add runtime integration now.  
Do not rewrite the project.

Final outcome:

1. `dev` merged into `main`.
2. `main` pushed to GitHub.
3. README no longer says implementation is missing.
4. Local validation command passes:
   ```bash
   mvn clean test -DskipITs
   ```
5. Final response to Pablo includes:
   - final branch
   - latest main commit hash
   - exact validation command
   - exact validation result
   - any remaining caveat
   - suggested final email text

---

## 2. Safety Rules

Do not run destructive commands unless explicitly approved by Pablo.

Do **not** run:

```bash
git reset --hard
git clean -fd
git push --force
git checkout -B dev
git checkout -B main
rm -rf
docker system prune
docker compose down -v
sudo
curl ... | bash
brew install ...
```

Allowed commands:

```bash
git status --short
git fetch origin
git checkout dev
git checkout main
git pull --ff-only origin dev
git pull --ff-only origin main
git merge --ff-only dev
git merge --no-ff dev
mvn clean test -DskipITs
git log --oneline -5
git branch --contains <commit>
git push origin main
```

If the working tree is dirty at the start, stop and report.

---

## 3. Required Final Branch Flow

Run from repository root.

```bash
git status --short
```

If output is not empty, stop and report the files.

Then:

```bash
git fetch origin
git checkout dev
git pull --ff-only origin dev
mvn clean test -DskipITs
```

If tests fail on `dev`, stop and report. Do not merge failing code.

If tests pass:

```bash
git checkout main
git pull --ff-only origin main
git merge --ff-only dev
```

If fast-forward merge succeeds:

```bash
mvn clean test -DskipITs
git push origin main
```

If fast-forward merge fails but there are no conflicts, use a normal merge:

```bash
git merge --no-ff dev -m "merge: bring customer account aggregation to main"
mvn clean test -DskipITs
git push origin main
```

If there are merge conflicts, stop and report. Do not resolve conflicts blindly.

---

## 4. README Patch Requirement

After `dev` is merged into `main`, inspect `README.md`.

If it still says anything like:

```text
It does not include the final Java Kafka Streams implementation yet.
```

or

```text
starter scaffold only
```

patch the README immediately.

Use this replacement section:

```md
## Current Implementation Status

This repository includes the core Java Kafka Streams implementation for the assignment.

Implemented:
- Account + Balance enrichment using a KTable-KTable join by `accountId`
- Customer + Accounts one-to-many aggregation by re-grouping accounts by `customerId`
- Avro-generated event models from `src/main/avro`
- Mapper classes for enriched output records
- TopologyTestDriver unit tests for the implemented stream-processing logic
- Local Maven validation using:

```bash
mvn clean test -DskipITs
```

Next step:
- Complete a full integration validation with a real local Kafka/Schema Registry runtime using Docker Compose.
```

Commit the README patch:

```bash
git add README.md
git commit -m "docs: update README implementation status"
mvn clean test -DskipITs
git push origin main
```

If the README is already accurate, do not modify it.

---

## 5. Optional Visual Docs Cleanup

This is optional and lower priority than code, tests, README, and push.

If this nested extracted package exists:

```text
docs/sdlc2-java-kafka-streams-avro-example_visual_design_docs/
```

and the final files already exist here:

```text
docs/architecture-visual-design.md
docs/diagrams/
```

then it is safe to remove the nested extracted package and commit the cleanup.

Only do this if it is obvious and low-risk.

Commands:

```bash
git status --short
ls docs/architecture-visual-design.md
ls docs/diagrams
```

If the correct final docs exist, remove the nested extracted folder:

```bash
rm -rf docs/sdlc2-java-kafka-streams-avro-example_visual_design_docs
git add -A docs
git commit -m "docs: organize visual architecture documentation"
mvn clean test -DskipITs
git push origin main
```

If uncertain, skip this cleanup. Do not block final submission on it.

---

## 6. Required Validation Wording

Use exact wording:

```text
mvn clean test -DskipITs passed locally using Kafka Streams TopologyTestDriver/unit tests.
```

Do not claim:

```text
Full Kafka integration test passed.
```

unless a real Kafka/Schema Registry integration run was actually completed.

Do not claim:

```text
GitHub Actions passed for dev.
```

unless verified.

Allowed wording after `main` push:

```text
The implementation is available on the main branch.
```

---

## 7. Final Acceptance Criteria

Before telling Pablo it is ready, verify:

```bash
git checkout main
git pull --ff-only origin main
git status --short
mvn clean test -DskipITs
git log --oneline -5
```

Expected result:

```text
Working tree clean.
Tests pass.
main contains Sprint 2 commit b4a19a5 or an equivalent merge commit containing it.
README does not say implementation is missing.
```

Functional acceptance criteria:

```text
Part 1 implemented:
  input.account + input.account.balance -> account.balance.enriched

Part 2 implemented:
  input.customer + grouped input.account -> customer.account.enriched

Testing:
  TopologyTestDriver/unit tests pass without Docker.
```

---

## 8. What to Return to Pablo

Return exactly this format:

```md
# Final Delivery Status

## 1. Branch Status
- Current branch:
- main pushed to origin: yes/no
- dev merged into main: yes/no

## 2. Latest Commits
Paste:

```bash
git log --oneline -5
```

## 3. Validation Command

```bash
mvn clean test -DskipITs
```

## 4. Validation Result
- Passed/failed:
- If failed, include exact failure summary.

## 5. README Status
- README updated: yes/no/not needed
- Stale implementation wording removed: yes/no

## 6. Remaining Caveat
Use this wording if applicable:

Runtime integration with a real Kafka/Schema Registry environment remains the next step. The current validation is Docker-free unit/topology testing.

## 7. Suggested Final Email

Hi Steven,

Please find below my submission for the Java Kafka Streams technical assignment.

Repository:
https://github.com/pabloelustondo/sdlc2-java-kafka-streams-avro-example

The implementation is available on the main branch.

Validation:
mvn clean test -DskipITs passed locally using Kafka Streams TopologyTestDriver/unit tests.

I also included a short submission summary explaining the original requirement, analysis, solution design, implementation status, testing approach, and next integration-testing step.

Best regards,
Pablo Miguel Elustondo
416-509-9109
pablo.elustondo@gmail.com
https://www.linkedin.com/in/pabloelustondo
```

---

## 9. If Something Goes Wrong

If `dev` tests fail:

```text
Do not merge.
Report the exact failing test or compile error.
```

If merge conflicts occur:

```text
Do not resolve blindly.
Report conflicted files.
```

If `main` tests fail after merge:

```text
Do not push final claim.
Report failure.
```

If README patch is the only pending issue and tests pass:

```text
Patch README, test again, push.
```

If the deadline is immediate:

```text
Prioritize:
1. main contains implementation
2. mvn clean test -DskipITs passes
3. README status is not misleading
4. email is sent
```

---

## 10. Submission Summary Document

Pablo has a separate submission summary document with prefix:

```text
pablo-elustondo
```

Do not rename it back to `sdlc2-*`.

Recommended file name:

```text
pablo-elustondo-java-kafka-streams-avro-submission-summary.md
```

If adding it to the repository, place it under:

```text
docs/submission/
```

But do not block final delivery on adding this document to the repo. It can also be attached directly to the email.

---

## 11. Final Reminder

The final submission should communicate:

```text
I understood the business problem.
I mapped it to Kafka topic contracts and keys.
I used KTable/current-state semantics.
I handled the one-to-many customer/accounts relationship.
I validated the topology with unit tests.
I identify real Kafka/Schema Registry integration as the next step.
```

Do not overclaim. Keep the final status precise and professional.
