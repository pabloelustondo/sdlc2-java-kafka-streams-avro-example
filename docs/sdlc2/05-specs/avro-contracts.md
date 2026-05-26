# Avro Contracts

## Source Schemas

```text
src/main/avro/CUSTOMER.avsc
src/main/avro/ACCOUNT.avsc
src/main/avro/BALANCE.avsc
```

## Output Schemas

```text
src/main/avro/ENRICHED_ACCOUNT_BALANCE.avsc
src/main/avro/ENRICHED_CUSTOMER_ACCOUNT.avsc
```

## Contract Notes

- `ENRICHED_ACCOUNT_BALANCE` embeds balance as a nested object.
- `ENRICHED_CUSTOMER_ACCOUNT` embeds an array of account objects.
- Customer-account output does not include balance data based on the provided schema.
- The implementation should avoid changing schemas unless the assignment explicitly permits it.

## Schema Evolution Notes

Future schema evolution should use backward-compatible changes where possible, such as adding nullable fields with defaults.
