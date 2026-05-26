# Topology Design

## Account + Balance

```text
accountsById = table(input.account)
balancesByAccountId = table(input.account.balance)

enriched = accountsById.join(balancesByAccountId, mapper)
enriched.toStream().to(account.balance.enriched)
```

## Customer + Accounts

```text
customersById = table(input.customer)
accountsById = table(input.account)

accountsByCustomerId = accountsById
  .groupBy((accountId, account) -> customerId)
  .aggregate(account list)

enrichedCustomers = customersById.leftJoin(accountsByCustomerId, mapper)
enrichedCustomers.toStream().to(customer.account.enriched)
```

## Aggregation Detail

A robust aggregation should avoid duplicate accounts when an account is updated. A map-like aggregate keyed by `accountId` is safer internally than a plain append-only list.

Final output can transform the map values into a sorted array/list before writing the Avro record.
