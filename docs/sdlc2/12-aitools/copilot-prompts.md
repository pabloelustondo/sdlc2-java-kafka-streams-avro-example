# GitHub Copilot Prompts

Use these prompts inside VS Code Copilot Chat.

## Topology Builder

```text
Create a Kafka Streams topology builder in Java for this project. Use KTables for input.customer, input.account, and input.account.balance. Join account and balance by accountId. Re-group accounts by customerId and aggregate them before joining with customers. Use the Avro generated classes from src/main/avro.
```

## TopologyTestDriver

```text
Create a JUnit 5 TopologyTestDriver test for the account.balance.enriched output. Load sample data from src/test/resources/sample-data and assert against src/test/resources/expected-output/account.balance.enriched.full.json.
```

## Mapper

```text
Create mapper methods to convert BIAN_ACCOUNT and BIAN_BALANCE into ENRICHED_ACCOUNT_BALANCE, and BIAN_CUSTOMER plus account list into ENRICHED_CUSTOMER_ACCOUNT.
```
