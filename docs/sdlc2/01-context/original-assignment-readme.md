# Kafka Streams Technical Assignment
**Customer, Account, and Balance Aggregation**

## Overview

This technical assignment evaluates your ability to design and implement **Kafka producers, consumers, and Kafka Streams applications** using **Avro‑encoded events**, **stream–table joins**, and **one‑to‑many relationships** in a financial‑services domain.

You will work with three input topics representing simplified **BIAN‑inspired domain models**:

- Customer
- Account
- Balance

You will then create **two derived output topics** using Kafka Streams joins.

You may use any Kafka/Event Streaming tech stack such as **Confluent/Apache Kafka/Redpanda**

---

## Business Context

- A **Customer** can own **multiple Accounts**
- Each **Account** has a **Balance**
- Events arrive independently for each entity
- Downstream systems require:
  - Accounts enriched with balance data
  - Customers enriched with all accounts they own

---

## Kafka Topics

### Input Topics

| Topic Name             | Key          | Value           |
| ---------------------- | ------------ | --------------- |
| `input.customer`        | `customerId` | `CUSTOMER` |
| `input.account`         | `accountId`  | `ACCOUNT`  |
| `input.account.balance` | `accountId`  | `BALANCE`  |

Schemas for all input topics are provided.

---

### Output Topics

| Topic Name                  | Description                     |
| --------------------------- | ------------------------------- |
| `account.balance.enriched`  | Account enriched with balance   |
| `customer.account.enriched` | Customer enriched with accounts |

Schemas for both output topics must be implemented in Avro.

---

## Assignment Tasks

### Part 1 – Account + Balance Join

**Goal**  
Create an enriched account view that combines account and balance information.

**Requirements**

- Consume from:
  - `account`
  - `account.balance`
- Join on `accountId`
- Produce to:
  - `account.balance.enriched`

**Expected Output**

- One record per account or balance update
- Balance embedded as a nested object
- Latest balance updates reflected in output

---

### Part 2 – (HARDER) Customer + Accounts Join (One‑to‑Many)

**Goal**  
Create a customer view enriched with all accounts owned by the customer.

**Requirements**

- Consume from:
  - `.customer`
  - `.account`
- Join on `customerId`
- A customer may have **multiple accounts**
- Produce to:
  - `customer.account.enriched`

**Expected Output**

- One record per customer or account update
- Customer record includes:
  - Customer attributes
  - A list of owned accounts
- Account updates should propagate to the customer output

---

## Output Data Models (Avro)

Two output models: 

[Enriched Account Balance Data](schemas/ENRICHED_ACCOUNT_BALANCE.avsc)
[Enriched Customer Account Data](schemas/ENRICHED_CUSTOMER_ACCOUNT.avsc)
