# Audience Manager – Real-Time Architecture

## 1. Objective

Design and implement a **real-time Audience Manager** that allows internal systems
(Credit Risk, Product Personalisation, Fraud Detection) to determine **cohort membership**
for a given user in **under 10ms**, with strong correctness guarantees.

The system must support:
- Complex behavioural cohorts
- Reuse of user aggregates across cohorts
- Incremental, event-driven updates
- Horizontal scalability

---

## 2. Explicit Scope

### In Scope
- Real-time / near-real-time cohort computation
- Behavioural and attribute-based cohorts
- Streaming feature computation
- Incremental cohort evaluation
- Low-latency cohort membership serving

### Explicitly Out of Scope
- Marketing batch exports
- Offline / SQL-based cohorting
- Historical backfills and batch recomputation
- User property CDC pipelines (assumed available as events)
- Campaign orchestration and execution

---

## 3. Core Design Principles

1. **Pre-compute, don’t query**
   - Cohort membership is never evaluated at request time.

2. **Feature-first architecture**
   - Reusable user aggregates are computed once and shared across cohorts.

3. **Streaming as the source of truth**
   - Kafka + Flink own correctness and time semantics.

4. **Strict separation of compute and serve**
   - Flink computes and decides.
   - Redis serves materialized results.

---

## 4. High-Level Architecture

```
Kafka (User Events)
│
▼
Flink Feature Computation Jobs
(event-time, stateful)
│
▼
Feature Update Stream (Kafka)
│
├──► (Optional) Redis User Feature Store
│
▼
Flink Cohort Evaluation Job
(boolean predicates only)
│
▼
Redis Cohort Store (Serving)
│
▼
Audience Query API (<10ms)
```

---

## 5. Input Data Model

### 5.1 User Events (Kafka)

Examples:
- app_opened  
- transaction  
- login_attempt

Each event may include **event attributes**, such as:
- device_type
- geo_location
- payment_method
- app_version

Characteristics:
- High throughput  
- Out-of-order delivery  
- Late arrivals  
- Requires event-time semantics

User attributes such as gender or credit score are assumed to be:
- Embedded in events, or  
- Emitted as standalone attribute-update events

---

## 6. Feature Computation Layer

### 6.1 Feature Catalog

Reusable behavioural rules are defined as **features**, derived from:
- Event counts
- Event attribute filters
- Rolling aggregations

Example:
```
{
"feature": "txn_count_7d",
"source": "transaction_events",
"aggregation": "COUNT",
"window": "7d"
}
```

Features are:
- Independently defined  
- Versioned  
- Computed exactly once  
- Shared across all cohorts

### 6.2 Feature Flink Jobs

- One or more jobs per event domain  
- `keyBy(user_id)` to localize state  
- Sliding windows implemented using:
  - `MapState<bucket_timestamp, count>`  
  - Event-time timers  
  - Late events handled via watermarks  
- Emit feature updates only when values change

Example output:
```
{
"user_id": "u123",
"feature": "txn_count_7d",
"value": 4,
"event_time": 1735000000
}
```

The feature update stream is the authoritative output of this layer.

---

## 7. Optional: Redis User Feature Store

### Purpose (Optional)

The Redis Feature Store is **not required** for cohort evaluation, but is included optionally to support:
- Synchronous feature access by online systems  
- Fraud / risk decision engines  
- Debugging and explainability  
- Operational inspection

### Data Model
```
Key: user:{user_id}:features
Value: Hash {
txn_count_7d → 4,
app_opened_count_1d → 1
}
```

### Semantics
- Values are overwritten, never incremented  
- Idempotent and replay-safe  
- Redis acts as a materialized view of Flink state

---

## 8. Cohort Definition Model

Cohorts are defined as boolean predicates over features and user attributes.

Example cohort:
```
gender == "female"
AND credit_score > 700
AND app_opened_count_1d >= 1
AND txn_count_7d < 5
```

Cohorts:
- Reference features by name  
- Are versioned and validated  
- Compile into lightweight evaluation logic

---

## 9. Cohort Evaluation Layer (Flink)

### 9.1 Inputs
The Cohort Flink job consumes:
- Feature update stream (Kafka)
- User attribute events (Kafka)


### 9.2 Per-User State
For each `user_id`, the Cohort job maintains:
```
UserFactState
├── user attributes
├── latest feature values
└── cohort membership flag
```

State is:
- Non-windowed  
- Small in size  
- Cheap to update

### 9.3 Incremental Evaluation
On any incoming update:
1. Update local state  
2. Re-evaluate the cohort predicate  
3. Compare with previous result  
4. Emit delta only if membership changes

```
false → true → ADD
true → false → REMOVE
```

This avoids unnecessary downstream writes.

### 9.4 Output

Membership delta event:
```
{
"user_id": "u123",
"cohort_id": "high_trust_less_tapped",
"action": "ADD"
}
```

---

## 10. Cohort Serving Store (Redis)

### Data Model
```
Key: user:{user_id}
Value: Set<cohort_id>
```

### Operations
- `SADD` on ADD  
- `SREM` on REMOVE  

This enables:
- **O(1)** membership checks  
- High QPS  
- Sub-10ms latency

---

## 11. Query API

### Request
`GET /cohorts/{cohort_id}/users/{user_id}`

### Execution
`SISMEMBER user:{user_id} {cohort_id}`

### Latency
- Redis lookup: < 1ms  
- End-to-end: ~3–5ms P99  

Flink is **never** on the serving path.

---

## 12. Correctness & Fault Tolerance

- Flink owns all event-time logic and state  
- Checkpointing provides exactly-once recovery  
- Redis writes are idempotent  

On restart:
- Flink restores state  
- Replays feature updates  
- Redis converges automatically  

Kafka + Flink remain the **source of truth**.

---

## 13. Why This Design Scales

- Aggregates are computed once and reused  
- Cohort evaluation is lightweight  
- No duplicated window logic  
- Clean separation of responsibilities  
- Optional feature store avoids over-engineering  
- Supports hundreds of cohorts efficiently

---

## 14. Summary

This design implements a **feature-driven, streaming-first Audience Manager**  
that continuously evaluates cohort membership and serves results in constant time.  
It balances **correctness, scalability, and operational simplicity** while remaining flexible  
enough to evolve with product requirements.
