# Topic Inspection

## Topics to Inspect

```text
input.customer
input.account
input.account.balance
account.balance.enriched
customer.account.enriched
```

## Useful Checks

- Topic exists.
- Partition count is correct.
- Key is populated.
- Output messages arrive after input messages.
- Output record count matches expected fixture count after sample load.
