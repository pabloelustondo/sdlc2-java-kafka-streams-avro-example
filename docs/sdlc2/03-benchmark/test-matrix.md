# Test Matrix

| ID | Scenario | Inputs | Expected Result | Test Level |
|---|---|---|---|---|
| T001 | Account + Balance join | ACC-1001 account and balance | Enriched account with nested balance | Unit |
| T002 | All account balances | all accounts and balances | 3 enriched account records | Unit |
| T003 | Customer with multiple accounts | CUST-001 + ACC-1001 + ACC-1002 | customer with 2 accounts | Unit |
| T004 | Customer with one account | CUST-002 + ACC-2001 | customer with 1 account | Unit |
| T005 | Balance update | updated balance for ACC-1001 | new enriched account output | Unit |
| T006 | Account update | account change for ACC-1002 | updated customer account output | Unit |
| T007 | Account before customer | account arrives first | output after customer arrives | Unit |
| T008 | Missing balance | account with no balance | behavior depends on join choice | Unit |
| T009 | Real Avro serialization | sample producer with Schema Registry | records are produced and consumed | Integration |
| T010 | Real Kafka topology run | Docker Compose Kafka runtime | output topics contain expected records | Integration |
