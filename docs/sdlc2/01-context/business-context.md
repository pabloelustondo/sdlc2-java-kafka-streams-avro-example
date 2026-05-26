# Business Context

## Domain

The example uses three simplified financial-services domain entities:

```text
Customer
Account
Balance
```

## Business Rules

- A customer can own multiple accounts.
- An account belongs to one customer.
- An account has a balance.
- Events arrive independently for each entity.
- Downstream systems require enriched views.

## Business Problem

The source topics are normalized and independent. Without a centralized enrichment pipeline, each downstream consumer would need to reconstruct account balances and customer-account relationships independently.

This causes:

- duplicated logic
- inconsistent joins
- more state management in downstream applications
- higher operational complexity

## Desired Outcome

Create two reusable enriched streams:

```text
account.balance.enriched
customer.account.enriched
```

These streams become business-ready views for consumers that need account/balance and customer/account relationships.
