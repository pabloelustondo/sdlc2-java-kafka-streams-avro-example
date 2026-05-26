# KTable Join POC Notes

## Goal

Prove that Account and Balance can be joined by `accountId` using KTables.

## Expected Behavior

- If account arrives first and balance later, output appears once both sides are present when using an inner join.
- If balance updates, a new enriched account record is emitted.
- If account updates, a new enriched account record is emitted.
