# Risks and Assumptions

## Assumptions

- Topic table names are authoritative: `input.customer`, `input.account`, and `input.account.balance`.
- Output topics are `account.balance.enriched` and `customer.account.enriched`.
- The sample output files are examples, not exhaustive expected output sets.
- The customer enriched output does not include balances because the provided enriched customer schema only includes account fields.

## Risks

| Risk | Impact | Mitigation |
|---|---|---|
| Topic-name inconsistency in assignment text | Producer/consumer mismatch | Centralize topic constants and document decision |
| Avro generated class names are uppercase | Java style friction | Use provided schema names unless intentionally refactoring |
| Aggregating account lists can produce unstable order | Flaky tests | Sort account list by accountId before output |
| KTable aggregation update/removal semantics can be tricky | Stale accounts in output | Use map-like aggregate or proper adder/subtractor functions |
| Unit tests do not validate real Schema Registry | Runtime failure hidden by tests | Add Docker/Testcontainers smoke test |
| Public repo accidentally includes private job context | Confidentiality issue | Keep repo generic and review before push |
