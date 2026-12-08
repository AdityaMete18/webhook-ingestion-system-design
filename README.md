# Webhook Ingestion at 1 TB/day: Idempotent, Durable Storage in Amazon S3

> **Status: design document (revision 2). No code has been written or run, and nothing has been load tested.**
> Every figure is a quote from documentation (linked), a calculation from stated assumptions, or a proposal. Section 14 lists the tests needed to prove the design; all are marked "Not run". A beginner-oriented glossary and Q&A live in [INTERVIEW.md](INTERVIEW.md).

| Tag | Meaning |
|---|---|
| **[AWS docs]** | Stated in an AWS documentation page listed in [section 16](#16-verification-status-and-references). |
| **[Assumption]** | A value chosen because the assessment does not specify it. Change it and recompute. |
| **[Proposal]** | A design choice or target. Not a measured fact. |
| **[Unverified]** | Believed true but not confirmed against documentation. Check before relying on it. |

## Contents

1. [Summary and decisions](#1-summary-and-decisions)
2. [Requirements and assumptions](#2-requirements-and-assumptions)
3. [Architecture and network](#3-architecture-and-network)
4. [Request flow](#4-request-flow)
5. [API contract](#5-api-contract)
6. [Idempotency, deduplication and concurrency](#6-idempotency-deduplication-and-concurrency)
7. [Capacity estimation](#7-capacity-estimation)
8. [Scaling and AZ-failure capacity](#8-scaling-and-az-failure-capacity)
9. [Reliability, data-loss guarantees and failure scenarios](#9-reliability-data-loss-guarantees-and-failure-scenarios)
10. [Security](#10-security)
11. [Monitoring and alerting](#11-monitoring-and-alerting)
12. [Cost](#12-cost)
13. [Technology choices and trade-offs](#13-technology-choices-and-trade-offs)
14. [Testing strategy](#14-testing-strategy)
15. [Revision notes and known limitations](#15-revision-notes-and-known-limitations)
16. [Verification status and references](#16-verification-status-and-references)

---

## 1. Summary and decisions

Webhook senders POST to an Application Load Balancer (ALB), which spreads requests over stateless Node.js/Express containers on ECS Fargate in three Availability Zones (AZs). Each container authenticates the request, derives an idempotency key from the authenticated event ID, and writes the event to S3 with a **conditional write** (`PutObject` with `If-None-Match: *`). S3 decides atomically whether the event is new. The container returns `2xx` only after S3 confirms; otherwise the sender retries, and the conditional write makes the retry safe.

| # | Decision | Reason |
|---|---|---|
| D1 | Write directly to S3, one object per event | Fewest components; S3 is both the durable store and the dedupe authority. |
| D2 | Deduplicate with S3 conditional writes | Atomic and strongly consistent; no second system to keep in sync. |
| D3 | No SQS, Redis or DynamoDB in the baseline | Each adds cost and a failure mode. SQS is a documented **optional** hardening step ([9.5](#95-optional-hardening-sqs-write-buffer-not-in-baseline)). |
| D4 | Return `2xx` only after S3 confirms | The sender's retry is our retry mechanism. |
| D5 | Keep the brief's stack (Node, Express, Fargate, ALB, Docker, CloudWatch) | No technical reason found to change it. |
| D6 | Private subnets with VPC endpoints, **no NAT Gateway** | Finalized in [3.2](#32-network-and-private-connectivity). |
| D7 | Three AZs, minimum 9 tasks | One AZ can fail with capacity left ([section 8](#8-scaling-and-az-failure-capacity)). |
| D8 | Shallow `/healthz`; event ID covered by the signature; senders re-sign every retry | See [5.2](#52-authentication-contract) and [5.1](#51-endpoints). |
| D9 | Batching events into larger objects is a **future** cost optimization | See [13.3](#133-future-optimization-batching). |

**Non-goals:** event ordering, downstream processing or querying, multi-Region disaster recovery.

---

## 2. Requirements and assumptions

**Functional.** Accept webhooks over HTTPS; treat repeated deliveries of one event as one; persist each unique event to S3; never acknowledge an event that is not stored.

**Non-functional.** 1 TB/day (the only volume the company states); bursts of 5x and a 5 KB average event are **my own design assumptions (A2, A3), not company requirements**; survive loss of one AZ; simple to operate; cost-aware.

| ID | Assumption | Value | Status |
|---|---|---|---|
| A1 | **Volume definition.** 1 TB/day is the *incoming* request payload, **including retries and duplicates**. Decimal TB (10^12 B). | | [Assumption] The assessment is ambiguous; see [7.1](#71-incoming-vs-unique-volume). |
| A2 | Average event size | 5 KB (5,000 B) | **Design assumption.** Not specified by the company; chosen by me. |
| A3 | Peak traffic | 5x the daily average rate, lasting minutes | **Design assumption.** Not specified by the company; chosen by me (including the duration). |
| A4 | Duplicate fraction `f` (share of incoming requests that repeat an earlier event) | Unknown. Worst case for storage is `f = 0`. | [Assumption] |
| A5 | End-to-end S3 `PUT` latency | 150 ms planning value | [Assumption] Measure it (T7). |
| A6 | Throughput of one 1 vCPU / 2 GB Fargate task | 500 requests/s | [Assumption] **Placeholder, no measurement behind it** (T7). |
| A7 | Retention | 30 days (illustration) | [Assumption] Real requirement unknown. |
| A8 | Senders retry on timeout, `5xx` and `429`, usually not on other `4xx`; **they re-sign every attempt with a fresh timestamp** | | [Assumption] Verify per provider ([5.2](#52-authentication-contract)). |
| A9 | Each sender supplies a **stable event ID**: unique per logical event and identical on every retry. **Required for onboarding a source** ([6.1](#61-the-key)). | | [Assumption] |
| A10 | Maximum body size | 256 KB | [Proposal] |
| A11 | Pricing reference Region | `us-east-1` list prices | See [section 12](#12-cost). Re-price for the real Region. |

Every figure that depends on A2 or A3 scales with them (event count and request cost scale inversely with size; compute scales with the peak multiplier); recompute if the company states different values.

**Open questions for the assessor:** the real payload size distribution and peak multiplier; burst arrival speed; sender retry window and timeout; retention and compliance (for example mandatory KMS or immutability); latency target; whether providers re-sign retries.

---

## 3. Architecture and network

```mermaid
flowchart LR
    S["Webhook senders"] -->|"HTTPS POST"| ALB["ALB, public subnets<br/>3 AZs, ACM certificate"]

    subgraph VPC["VPC, one Region: private subnets in 3 AZs, no NAT, no internet route"]
        direction LR
        T["Fargate tasks<br/>Node.js + Express<br/>spread over AZ a, b, c"]
        GW["S3 gateway endpoint"]
        IF["Interface endpoints<br/>ecr.api, ecr.dkr,<br/>logs, secretsmanager"]
    end

    ALB --> T
    T -->|"PutObject<br/>If-None-Match: *"| GW
    GW --> S3[("S3 bucket<br/>one object per event")]
    T -.-> IF
    IF -.-> CWL["CloudWatch Logs"]
    IF -.-> SM["Secrets Manager"]
    IF -.-> ECR["ECR image pulls"]
    AS["ECS Service Auto Scaling"] -.->|"task count"| T
```

### 3.1 Components

| Component | Role |
|---|---|
| ALB | TLS termination, load balancing, health checks. For ALBs, cross-zone load balancing is on at the load-balancer level [AWS docs]. |
| ECS Fargate service | Runs the containers; tasks spread over three private subnets. |
| Express app | Authenticates, builds the key, writes to S3, maps the result to HTTP. Stateless. |
| S3 bucket | Durable store and dedupe authority. S3 Standard stores data across a minimum of 3 AZs by default [AWS docs]. |
| Secrets Manager | Per-source signing secrets [Proposal]. |
| CloudWatch | Logs, metrics, alarms, autoscaling inputs. |

### 3.2 Network and private connectivity

**Decision (D6):** the ALB sits in public subnets; tasks run in private subnets with **no NAT Gateway and no route to an internet gateway**. Everything tasks need is reached through VPC endpoints:

| Endpoint | Type | Why it is needed |
|---|---|---|
| S3 | Gateway | Event writes. Also required because ECR stores image layers in S3 [AWS docs: ECR]. No additional charge [AWS docs: gateway endpoints]. |
| `ecr.api`, `ecr.dkr` | Interface | Image pulls. Fargate platform version 1.4.0+ needs both ECR endpoints plus the S3 gateway endpoint [AWS docs: ECR]. |
| `logs` | Interface | Required when tasks use the `awslogs` driver and the VPC has no internet gateway [AWS docs: ECS]. |
| `secretsmanager` | Interface | Reading signing secrets [AWS docs: ECS says tasks "might need" it for Secrets Manager]. |

Notes:

- ECS interface endpoints are **not** required for Fargate tasks [AWS docs: ECS].
- Interface endpoint security groups must allow inbound TCP 443 from the task subnets [AWS docs: ECS].
- ECR pull-through cache would require a NAT gateway [AWS docs: ECR]; this design does not use it.
- Application metrics are emitted through log lines (CloudWatch Embedded Metric Format) so no `monitoring` endpoint is planned. [Unverified] Confirm the format and any extra endpoint in CloudWatch documentation.
- Interface endpoints are billed per endpoint per AZ-hour plus per GB processed [AWS docs]. A NAT-based alternative costs about the same order of money at this scale ([12.3](#123-private-connectivity-cost)), so the deciding factor is removing the internet egress path.

---

## 4. Request flow

```mermaid
sequenceDiagram
    participant S as Sender
    participant T as Fargate task (via ALB)
    participant B as S3 bucket

    S->>T: POST /v1/webhooks/acme, event E1
    T->>T: size, timestamp, signature (covers E1)
    T->>T: key = sha256(source:E1)
    T->>B: PutObject key, If-None-Match: *
    alt first time
        B-->>T: 200 OK
        T-->>S: 200 stored
    else already stored
        B-->>T: 412 Precondition Failed
        T-->>S: 200 duplicate
    end
    Note over S,T: Lost-ack case: the 200 never arrives, the sender retries<br/>with a fresh signature, S3 returns 412, sender gets 200 duplicate
```

| Step | Action | Failure response |
|---|---|---|
| 1 | Read the **raw** body (size-capped). Do not use `express.json()` first; the signature is over exact bytes. | `413` |
| 2 | Resolve `source` from the path (allowlist) and load its secret. | `404` |
| 3 | Check timestamp tolerance and HMAC over `timestamp.eventId.body`. | `401` |
| 4 | Validate event ID format and that the body is JSON. | `400` |
| 5 | `key = events/v1/<hh>/<sha256(source:eventId)>.json` | |
| 6 | Build envelope (`source`, `eventId`, `receivedAt`, original JSON embedded unchanged). | |
| 7 | `PutObject` with `IfNoneMatch: "*"` and a checksum. | see below |
| 8 | Map S3 result to HTTP. | |

| S3 result | Response |
|---|---|
| `200 OK` | `200 stored` |
| `412 Precondition Failed` (object exists) | `200 duplicate` |
| `409 ConditionalRequestConflict` | Retry with jittered backoff within a time budget, then `503` |
| `503 Slow Down`, other `5xx`, timeout after SDK retries | `503` |
| `403` | `503` and page immediately (IAM or bucket-policy fault) |

Pseudocode (explanatory only, not tested code):

```text
verify(timestamp within tolerance, HMAC(secret[source], ts + "." + eventId + "." + raw))  -> else 401
validate(eventId matches [A-Za-z0-9_-]{1,128}; raw is valid JSON)                         -> else 400
key = "events/v1/" + hash[0..2] + "/" + hash + ".json",  hash = sha256(source + ":" + eventId)
loop up to N attempts within a time budget:
    r = S3.PutObject(key, envelope, IfNoneMatch="*", checksum)
    ok -> 200 stored | 412 -> 200 duplicate | 409 -> backoff, retry | else -> 503
503 if still unresolved
```

---

## 5. API contract

### 5.1 Endpoints

| Method and path | Purpose |
|---|---|
| `POST /v1/webhooks/{source}` | Receive one event. `{source}` is a registered name in `[a-z0-9-]`; each source has its own secret. |
| `GET /healthz` | ALB health check. **Shallow: confirms the process is up and does not call S3, Secrets Manager or any dependency.** |

**Why `/healthz` stays shallow (health-check behavior, corrected in this revision).**

- When *all* targets fail health checks in *all* enabled AZs, an ALB **fails open** and routes to all targets regardless of health [AWS docs]. A deep check therefore cannot protect the service from a total dependency outage; the ALB would route to the failing tasks anyway.
- The ECS service scheduler **replaces tasks the load balancer marks unhealthy**; with no grace period set (the default is 0) it does so immediately [AWS docs]. An S3 problem is not fixed by replacing tasks, so a deep check would cause task churn exactly when capacity is needed. Partial failures also pull some targets out of rotation and concentrate load on the rest.
- Per-request S3 failures already surface as `503`s, metrics and alarms.
- Set `healthCheckGracePeriodSeconds` to cover container startup so slow starts are not replaced [AWS docs]. Alarm on unhealthy host count. The ALB also supports a minimum-healthy-targets threshold for the fail-open decision [AWS docs]; whether to change it from the default is decided after load testing.

### 5.2 Authentication contract

This is a generic contract defined by this design. Real providers use their own header names and signing formats; a per-source adapter maps them. [Assumption] The pattern "timestamp plus raw body, HMAC-SHA256" is widely used; one third-party description is [Hookdeck's Stripe verification page](https://hookdeck.com/webhooks/stripe/verify).

```http
POST /v1/webhooks/acme
Content-Type: application/json
X-Event-Id: evt_01HZX9...        # unique per logical event, SAME on every retry
X-Timestamp: 1765000000          # unix seconds, FRESH on every attempt
X-Signature: sha256=<hex>        # HMAC-SHA256(secret, "<timestamp>.<eventId>.<raw body>")
```

Rules:

| # | Rule | Why |
|---|---|---|
| S1 | **The event ID is inside the signed string** (or is read from the signed body). | If only the body were signed, anyone holding one captured request could resend the same body with new event IDs and defeat deduplication, or pre-claim IDs. With S1, only the holder of the source's secret can create an object in that source's key space. |
| S2 | **The sender signs every attempt with a fresh timestamp**, keeping `eventId` and body identical. | The idempotency key does not contain the timestamp or signature, so retries still deduplicate. |
| S3 | Reject timestamps outside a tolerance window in either direction (5 minutes [Proposal]). | Bounds replay of captured requests. |
| S4 | Validate the event ID against `[A-Za-z0-9_-]{1,128}`. | Keeps the signed string and the hashed input unambiguous. |
| S5 | A leaked source secret lets an attacker pre-claim that source's event IDs. Rotate secrets (two active at once) and alarm on unusual ID patterns or `401` spikes. | Residual risk, bounded to one source. |

> **Retry hazard.** If a provider re-sends the *original* signature on retries, any retry arriving after the tolerance window is rejected with `401`, and most senders do not retry `4xx`. The event would then be lost. Confirm each provider re-signs per attempt (open question), and test it (T16). Widening the tolerance window to cover the retry horizon is not recommended because it widens the replay window too.

### 5.3 Responses

| Status | Body | When | Sender retries? (A8) |
|---|---|---|---|
| `200` | `{"status":"stored","eventId":"..."}` | First delivery stored | No |
| `200` | `{"status":"duplicate","eventId":"..."}` | Already stored | No |
| `400` | `{"error":"invalid_request"}` | Bad event ID or JSON | Usually no |
| `401` | `{"error":"invalid_signature"}` | Bad signature or stale timestamp | Usually no |
| `404` | `{"error":"unknown_source"}` | Unregistered source | Usually no |
| `413` | `{"error":"payload_too_large"}` | Over the limit | Usually no |
| `503` | `{"error":"temporarily_unavailable"}`, optional `Retry-After` | S3 trouble, shutting down | Yes |

`duplicate` is a `200` on purpose: from the sender's view the event was delivered, so it should stop retrying.

### 5.4 Stored object

- **Key:** `events/v1/<hh>/<sha256 hex>.json` (`<hh>` = first two hex characters). The key contains no date ([6.2](#62-why-the-key-has-no-date)).
- **Body:** JSON envelope with `source`, `eventId`, `receivedAt` and `payload`, where `payload` is the original JSON text embedded unchanged (string concatenation after validating it), preserving the original bytes.
- Send a checksum with the upload so S3 verifies integrity in transit [AWS docs: PutObject checksum options].

---

## 6. Idempotency, deduplication and concurrency

> *Idempotent* means doing something twice has the same effect as doing it once. Senders retry when unsure whether a delivery succeeded, so the same event can arrive repeatedly, even simultaneously on different servers. We need exactly one stored copy.

### 6.1 The key

`key = sha256(source + ":" + eventId)`, where `eventId` is authenticated (S1). Scoping by `source` prevents cross-sender collisions.

**The baseline requires a stable event ID from every source** (A9): unique per logical event and identical on every retry. A request without a valid event ID is rejected with `400`, and a source that cannot provide one is not onboarded.

**Why there is no body-hash fallback.** Hashing the body would treat any two legitimate events with identical bodies (a repeated status update, a heartbeat, the same notification sent twice on purpose) as one event and silently discard the second. That is undetectable data loss, which is worse than the duplicates it removes. If a provider truly cannot supply an ID, the options are to ask the provider to add one, or to use a provider-defined unique field inside the signed body (for example a delivery ID) after reviewing it with the data owner. Either must be documented per source as a known risk; neither is part of this baseline [Proposal].

### 6.2 Why the key has no date

A key containing the receive date would change for a retry after midnight and bypass deduplication. Date organization, if needed, is done downstream.

### 6.3 What S3 guarantees [AWS docs]

- `If-None-Match: *` writes only if no object with that key exists; otherwise `412 Precondition Failed` ([conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)).
- For concurrent conditional writes to one key, the first to finish succeeds and the rest get `412`.
- `409 ConditionalRequestConflict` means a conflicting operation occurred during the upload; for `PutObject` AWS says to retry ([PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html)). The user guide describes a concurrent delete as one cause.
- `If-None-Match` needs only `s3:PutObject`, and only applies to the **current version** in a versioned bucket.
- A success response means the entire object was added; S3 never adds partial objects.
- Strong read-after-write consistency ([S3 FAQs](https://aws.amazon.com/s3/faqs)).

### 6.4 Race conditions

| # | Situation | Outcome |
|---|---|---|
| R1 | Two tasks receive the same event simultaneously | S3 lets the first finish succeed; the other gets `412` (or `409`, retried into `412`). One object; both requests answered `200`. |
| R2 | Event stored but response lost, task crashed after the write, or sender retried while the first attempt was in flight | Retry gets `412` and `200 duplicate`. One object. |
| R3 | Same event ID, **different body** | First write wins; later body is dropped as a duplicate. **Not detected by default** (needs a read); an optional sampled checksum comparison could be added [Proposal]. |
| R4 | Captured signed request replayed | Same ID, so a duplicate, no new object. |
| R5 | Same body resent with a different, unsigned event ID | Rejected: the ID is part of the signature (S1). |
| R6 | Delete during write, or bucket versioning on | A delete marker as the current version lets the write succeed again. The task role has no delete permission, and versioning stays off ([9.3](#93-retention-and-deletion-limits)). |

Inside a task there is no shared mutable state: the one shared decision, "is this event new?", is made by S3. A per-task in-memory cache was rejected because retries usually land on a different task and it adds a second source of truth.

### 6.5 Limits

- The dedupe window equals the object's lifetime ([9.3](#93-retention-and-deletion-limits)).
- Each duplicate attempt is a billed S3 request ([12.2](#122-s3-request-and-storage-cost)).

---

## 7. Capacity estimation

### 7.1 Incoming vs unique volume

Two quantities are easy to confuse, so they are kept separate (A1, A4):

| Quantity | Definition | Drives |
|---|---|---|
| **Incoming** | Everything senders deliver, retries included. Fixed at 1 TB/day = **200,000,000 requests/day** at 5 KB. | ALB, Fargate, S3 `PUT` attempts, `PUT` cost |
| **Unique** | `Incoming x (1 - f)`. | S3 storage and object count |

Because duplicates are *part of* the 1 TB, they do not add load on top of it. Worst case for storage and object count is `f = 0`, so the design is sized with `f = 0`. Illustration of how the numbers move (`f` values are examples, not estimates):

| `f` | Unique events/day | Stored per day | S3 `PUT` attempts/day | `PUT` cost/day (A11 prices) |
|---|---|---|---|---|
| 0% (worst case for storage) | 200,000,000 | 1.00 TB | 200,000,000 | $1,000 |
| 5% | 190,000,000 | 0.95 TB | 200,000,000 | $1,000 |
| 20% | 160,000,000 | 0.80 TB | 200,000,000 | $1,000 |

`PUT` attempts do not shrink with `f` because a duplicate still costs a request ([12.2](#122-s3-request-and-storage-cost)).

### 7.2 Traffic (A1-A3)

| Quantity | Calculation | Result |
|---|---|---|
| Events per day | 10^12 / 5,000 | 200,000,000 |
| Average rate | 200,000,000 / 86,400 s | about 2,315/s |
| Average throughput | 2,315 x 5,000 B | about 11.6 MB/s (93 Mbit/s) |
| Peak rate (5x) | 2,315 x 5 | about 11,574/s |
| Peak throughput | 11,574 x 5,000 B | about 57.9 MB/s (463 Mbit/s) |

Payload bytes only; headers, TLS and the envelope add more.

### 7.3 Concurrent S3 writes (Little's Law: in flight = rate x latency)

| Load | Calculation (A5 = 0.15 s) | In flight |
|---|---|---|
| Average | 2,315 x 0.15 | about 347 |
| Peak | 11,574 x 0.15 | about 1,736 |
| Per task at peak (39 tasks) | 1,736 / 39 | about 45 |

**SDK connection limit [AWS docs: [Configure maxSockets in Node.js](https://docs.aws.amazon.com/sdk-for-javascript/v3/developer-guide/node-configuring-maxsockets.html)].** In Node.js the AWS SDK for JavaScript v3 uses a `maxSockets` value of **50 per origin** unless you supply a value or an `Agent`; requests beyond that queue until a socket frees up. All event writes go to one bucket hostname, so each task effectively has one pool of 50 [inference from "per origin"]. The 45 in flight per task above is already close to 50, and it rises when tasks are lost or S3 is slower:

| Case (A5 = 0.15 s unless noted) | Calculation | In flight per task | vs default 50 |
|---|---|---|---|
| Peak, all 39 tasks | 1,736 / 39 | about 45 | just under |
| Peak, one AZ lost (26 tasks) | 1,736 / 26 | about 67 | **over** |
| Peak, S3 latency doubles to 0.30 s, 39 tasks | 11,574 x 0.30 / 39 | about 89 | **over** |
| Both of the above | 11,574 x 0.30 / 26 | about 134 | **over** |

Over the limit, requests queue inside the process, latency rises, and senders can time out at exactly the moments the design relies on retries. **Tune and test:** set an explicit HTTPS `Agent` (`maxSockets` with headroom above the planned per-task concurrency, keep-alive on) and request and connection timeouts. More sockets cost memory and CPU, so the right value comes from T7, T8 and T10, not from picking a large number. Track socket queueing in those tests.

### 7.4 Compute (depends on placeholder A6)

1 vCPU / 2 GB tasks, run at 60% of 500 req/s = 300 req/s [Proposal].

| Load | Calculation | Tasks |
|---|---|---|
| Average | 2,315 / 300 | 8 |
| Peak | 11,574 / 300 | **39** |
| Minimum floor | 3 per AZ x 3 AZs | **9** |
| Maximum cap | safety limit | 50 |

At peak that is 39 vCPU. **The default Fargate On-Demand vCPU quota is 6** [AWS docs: [ECS service quotas](https://docs.amazonaws.cn/en_us/AmazonECS/latest/userguide/service-quotas.html), China-Region mirror; confirm in your Service Quotas console]. Request an increase before launch.

### 7.5 Storage

| Quantity | Calculation (`f = 0`) | Result |
|---|---|---|
| Objects per 30 days | 200M x 30 | 6 billion |
| Data per 30 days | 1 TB x 30 | 30 TB |
| Data per year without expiry | 1 TB x 365 | 365 TB |

### 7.6 S3 request rate

S3 supports at least 3,500 `PUT/COPY/POST/DELETE` requests per second per partitioned prefix, with no limit on prefixes; scaling is gradual and `503 Slow Down` can occur meanwhile [AWS docs: [S3 performance](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)]. Our 256 hash prefixes give about 11,574 / 256 = **45 requests/s per prefix** at peak. AWS also states that unique key naming is not required for performance [AWS docs: [re:Post article](https://aws.amazon.com/premiumsupport/knowledge-center/s3-object-key-naming-pattern)], so the prefix is a harmless spreader, not a requirement. Handle `503 Slow Down` on a cold ramp-up with retries; it is not billed ([12.2](#122-s3-request-and-storage-cost)).

---

## 8. Scaling and AZ-failure capacity

**Scaling policy.** ECS target tracking on `ALBRequestCountPerTarget`, whose target is the average request count per target **per minute** [AWS docs: [Application Auto Scaling API](https://docs.aws.amazon.com/autoscaling/application/APIReference/API_TargetTrackingScalingPolicyConfiguration.html)]. 300 req/s per task is **18,000 requests/minute** [Proposal]. ECS scales out proportionally and scales in more gradually, and scale-in is off during deployments [AWS docs: [ECS target tracking](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/service-autoscaling-targettracking.html)].

**Launch limits.** Fargate allows a burst of 100 tasks and 20 tasks/s sustained [AWS docs: [Fargate throttling](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/throttling.html)]; 9 to 39 tasks is well inside that. Time for a new task to become healthy is **not measured**.

**ALB capacity.** ALBs scale automatically; for sudden spikes AWS offers LCU reservation (minimum request 100 LCU) [AWS docs: [capacity reservations](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/capacity-unit-reservation.html)]. Decide after T8.

**5x burst risk.** Autoscaling reacts after load rises. If bursts arrive in seconds, tasks are briefly overloaded, senders see errors and retry (safe, but adds load). Mitigations, cheapest first: 60% scale-out target; higher minimum; scheduled scaling; ALB capacity reservation.

### AZ-failure capacity (A6 = 500 req/s per task)

| Scenario | Calculation | Verdict |
|---|---|---|
| Average load, 9 tasks, one AZ lost | 6 x 500 = 3,000 vs 2,315 needed | OK (77% busy) |
| Peak load, 39 tasks, one AZ lost | 26 x 500 = 13,000 vs 11,574 needed | OK but tight (89% busy); autoscaling then adds tasks |
| Same peak, only 2 AZs, 39 tasks | 20 x 500 = 10,000 vs 11,574 needed | **Insufficient** |

Three AZs mean each survivor carries half the load after a failure instead of all of it. These figures inherit placeholder A6.

### Graceful shutdown

- ECS deregisters a task from the ALB before sending `SIGTERM` [AWS docs: [graceful shutdowns](https://aws.amazon.com/blogs/containers/graceful-shutdowns-with-ecs/)].
- Fargate `stopTimeout` defaults to 30 s, maximum 120 s, then `SIGKILL` [AWS docs: [ECS Fargate Spot best practices](https://docs.aws.amazon.com/AmazonECS/latest/bestpracticesguide/ec2-and-fargate-spot.html)].
- The target-group deregistration delay defaults to 300 s [AWS docs: [target group attributes](https://docs.aws.amazon.com/elasticloadbalancing/latest/APIReference/API_TargetGroupAttribute.html)]. Requests here finish in well under a second, so 30-60 s is proposed.
- On `SIGTERM` the app stops accepting connections, drains in-flight requests, and exits before `stopTimeout`. Make Node the container's main process (or use a small init) so the signal arrives.
- [Unverified] A commonly reported Node/ALB issue: a Node keep-alive timeout shorter than the ALB idle timeout can cause intermittent `502`s. Set it higher and test (T11).

---

## 9. Reliability, data-loss guarantees and failure scenarios

### 9.1 Retry ownership

| Hop | Owner | Policy |
|---|---|---|
| Sender to ALB | Sender | Their policy (A8). **The durability backstop.** |
| Task to S3 | AWS SDK, then handler | See [9.2](#92-sdk-behavior-and-duplicate-billing). Total handler time budget stays below the shortest sender timeout we must support (unknown). |

### 9.2 SDK behavior and duplicate billing

**AWS SDK for JavaScript v3 [AWS docs unless noted]**

- `IfNoneMatch` is a field of `PutObjectCommandInput` in published `@aws-sdk/client-s3` type definitions (checked in v3.823.0, [type definitions](https://app.unpkg.com/@aws-sdk/client-s3@3.823.0/files/dist-types/commands/PutObjectCommand.d.ts)). **Pin v3.823.0 or later** and verify with T2. Earlier versions were not checked.
- Default retry mode is `standard` with 3 total attempts, configurable with `maxAttempts` or `ConfiguredRetryStrategy` ([retry behavior](https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html), [util-retry](https://npmjs.com/package/@aws-sdk/util-retry)). Set it explicitly.
- The SDK's retryable status lists are transient `400, 408, 500, 502, 503, 504` and throttling `400, 403, 429, 502, 503, 509`. `409` and `412` are not in them, so **the handler must treat `412` and `409` itself**, as in [section 4](#4-request-flow). [Unverified] Confirm the exact error name and `$metadata.httpStatusCode` shape for `412` in T2.

**Duplicate-request billing**

- In general S3 bills `200 OK` and `4XX` responses and does **not** bill `5XX` responses such as `503 Slow Down`. A table lists specific `3XX/4XX` error codes that are not billed ([billing for error responses](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ErrorCodeBilling.html)).
- A `412 PreconditionFailed` is a `4XX`. Only part of the exception table was reviewed and `412 PreconditionFailed` was not seen in it, so **assume every duplicate costs one request**, and confirm in T13.

### 9.3 Retention and deletion limits

Deduplication state is the existence of the object, so deleting an object both removes the data **and** reopens its ID for storage.

| Mechanism | Effect | Decision |
|---|---|---|
| Lifecycle **expiration** after N days | Deletes objects; later duplicates of an expired ID are stored again. | Allowed. N must exceed the longest sender retry horizon plus downstream consumption time (unknown, A7 is a placeholder). The task role's IAM deny does **not** govern lifecycle, so restrict who can edit lifecycle rules and alert on changes [Proposal]. |
| Task-role deletes | None possible (no `s3:DeleteObject`). | Enforced by IAM. |
| Bucket versioning | A delete marker becomes the current version and `If-None-Match` then lets the write succeed [AWS docs]. | **Off** in the baseline. |
| S3 Object Lock | Works only with versioning; a locked version cannot be deleted by lifecycle expiration; delete markers are *not* protected; it cannot be disabled once on [AWS docs: [Object Lock](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-managing.html)]. | **Not in the baseline.** If immutability is required, decide early, keep `s3:DeleteObject` denied (blocks delete markers), and retest deduplication (T14). |
| Lifecycle **transitions** | See below. | Do not use for these objects. |

**Lifecycle 128 KB default [AWS docs].** Since September 2024, new or modified lifecycle configurations apply a default minimum object size of 128 KB for transitions ([announcement](https://aws.amazon.com/about-aws/whats-new/2024/09/amazon-s3-default-minimum-object-size-lifecycle-transition-rules)). The `TransitionDefaultMinimumObjectSize` setting has two values: `all_storage_classes_128K` (objects under 128 KB do not transition to any class) and `varies_by_storage_class` (objects under 128 KB *can* transition to Glacier Flexible Retrieval and Deep Archive). A custom `ObjectSizeGreaterThan`/`ObjectSizeLessThan` filter always overrides the default ([API reference](https://docs.aws.amazon.com/boto3/latest/reference/services/s3/bucketlifecycleconfiguration/transition_default_minimum_object_size.html)). Consequences for 5 KB events:

- With the default, lifecycle **transitions skip our objects entirely**: nothing is paid and nothing is saved. Expiration is a separate action and is unaffected.
- **Set `all_storage_classes_128K` explicitly** and do not add size filters or `varies_by_storage_class` rules for tiny objects. Overriding would pay a transition request per object. For scale, Standard-IA transitions are priced at $0.01 per 1,000 requests [AWS docs: [S3 pricing](https://aws.amazon.com/s3/pricing/)], which for 200 million objects/day would be about **$2,000/day**, twice the write cost. (An earlier revision presented this as a default risk; it applies only if the default is overridden.)
- Cheaper storage for old data requires batching or compaction first ([13.3](#133-future-optimization-batching)).

### 9.4 Data-loss guarantees (exact wording)

**What the design guarantees.** When a request returns `200`, S3 had confirmed the full object was stored, or that an object already existed for that key, at the time of the response (D4; S3 never stores partial objects [AWS docs]). There is no code path that acknowledges before that.

**What it does not guarantee:**

| Not covered | Notes |
|---|---|
| Events never acknowledged | If S3 or the service is unavailable longer than a sender's retry window, that sender drops the event. Inherent to any receiver; see [9.5](#95-optional-hardening-sqs-write-buffer-not-in-baseline) for the partial mitigation. |
| Loss after acknowledgement by deletion | Lifecycle expiration, an administrator, or account-level events ([9.3](#93-retention-and-deletion-limits)). |
| Region-wide outage | Out of scope; cross-Region replication is a future option. |
| Same ID, different body | Second body silently dropped (R3). |
| Absolute durability | S3 Standard is *designed for* 99.999999999% durability across 3+ AZs [AWS docs: [storage classes](https://aws.amazon.com/s3/storage-classes/)]; that is a design target, not a guarantee. |
| Rejected valid events | A bad deploy or secret rotation producing `4xx` may not be retried by senders. |

### 9.5 Optional hardening: SQS write buffer (not in baseline)

An earlier statement that a queue "does not remove" outage exposure was too strong. The accurate picture:

```mermaid
flowchart LR
    ALB["ALB"] --> I["Ingest tasks<br/>authenticate, validate"]
    I -->|"SendMessageBatch"| Q[("SQS standard queue")]
    Q --> W["Writer tasks"]
    W -->|"PutObject If-None-Match: *"| S3[("S3 bucket")]
```

| | Direct to S3 (baseline) | With SQS buffer |
|---|---|---|
| `2xx` means | Event is in S3 | Event is durably queued [AWS docs: SQS stores messages redundantly on multiple servers] |
| During an S3-only outage or throttling | Ingest returns `503`; durability relies on sender retries | Ingest keeps accepting. The queue retains messages for 4 days by default, up to 14 days (60 s minimum) [AWS docs: [SQS quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html)]; writers drain when S3 recovers |
| Ingest depends on | S3 | SQS |
| Dedupe authority | S3 conditional write | **Still S3 conditional write**, in the writer. Standard queues deliver at-least-once [AWS docs], which the idempotent write absorbs |
| Does not help with | | ALB, ingest tier, Region failures; poison messages need a dead-letter queue; the backlog must be drainable (writer capacity above arrival rate) |

**Message-handling rules (required if this option is adopted).**

- **Never delete before S3 confirms.** Receiving a message does not remove it; it is hidden for the visibility timeout (default 30 s, maximum 12 hours) and becomes visible again if it is not deleted [AWS docs: [SQS quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html), [SQS message operations](https://docs.aws.amazon.com/sdk-for-python/v1/guide/sqs-message-operations.html)]. The writer deletes a message **only** after S3 returned `200` (stored) or `412` (confirmed duplicate). On `409`, `503`, timeout or `403`, it does **not** delete; the message is redelivered, and after the maximum receive count it moves to a dead-letter queue [AWS docs: [SQS details](https://aws.amazon.com/sqs/details)].
- **Check every batch entry.** A batch call can succeed overall while individual entries fail; each entry's result is reported separately in `Successful` and `Failed` lists [AWS docs: [DeleteMessageBatch](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_DeleteMessageBatch.html), SQS message operations]. This applies to:
  - **Ingest `SendMessageBatch`:** match each entry to the request that produced it. Return `200` only for requests whose entry is in `Successful`; return `503` for the rest so the sender retries. Never return `200` because the HTTP call to SQS succeeded.
  - **Writer `DeleteMessageBatch`:** inspect `Failed`. A failed delete is safe (the message is redelivered, the idempotent write returns `412`, and the message is deleted on the next pass) but a persistent failure rate should alarm.
- **Size the visibility timeout** above the writer's worst-case S3 retry budget; otherwise a message can be redelivered while still being written (harmless because of the conditional write, but wasteful).

Extra cost (not the S3 `PUT` bill, which is unchanged). SQS bills every API action as a request, one request carries 1-10 messages up to 1 MiB, and each 64 KB chunk of payload counts as one request [AWS docs: [SQS pricing](https://aws.amazon.com/sqs/pricing/)]:

- Batched (10 events, about 50 KB, per call): 20M send + 20M receive + 20M delete = 60M requests/day, about **$24/day** at $0.40 per million.
- Single-message sends: 200M + 20M + 20M = 240M requests/day, about **$96/day**.
- The $0.40 per million figure is from third-party pricing summaries, not read from the AWS page ([Unverified], see 12.1).
- Maximum SQS message size is 1 MiB, above our 256 KB body cap [AWS docs].

**Value judgment.** S3 Standard is designed for 99.99% availability [AWS docs: S3 FAQs], which is about 52.6 minutes per year by that target (0.0001 x 525,600 min). The buffer matters only if senders' retry windows are shorter than the S3 impairment you must tolerate, or if "no loss during an S3 outage" is a contractual requirement. **Adopt it if** the open question on sender retry windows comes back short or absent; otherwise the extra service, queue monitoring and consumer tier are not justified. Adopting it does not change the key, signature or dedupe design.

### 9.6 Failure scenarios

| Failure | Detection | Behavior | Recovery |
|---|---|---|---|
| Task crash | ECS, ALB | In-flight requests fail; senders retry | ECS replaces the task |
| Deployment | Deployment events | Graceful drain ([section 8](#graceful-shutdown)) | Roll back on alarm |
| AZ outage | Healthy hosts per AZ | ALB routes to surviving AZs | Autoscaling adds tasks |
| S3 `503 Slow Down` | S3 error metric | SDK retry, then `503` (not billed) | Clears as S3 scales [AWS docs] |
| S3 5xx or timeout | Same | `503` | Sender retries |
| `403` from S3 | `403` count | All writes fail | Fix IAM or bucket policy; page |
| Burst outruns scaling | p99, 5xx | Slow or failed requests; retries | Raise minimum, schedule, reserve LCU |
| Fargate vCPU quota reached | ECS service events | Cannot add tasks | Quota increase beforehand (T12) |
| Deep dependency failure marks tasks unhealthy | Unhealthy host count | Avoided: `/healthz` is shallow | n/a |
| Retry storm after an outage | Request spike | Senders replay backlog | Headroom and scale-out thresholds |
| Secret rotated or clock skew | `401` spike | Valid events rejected | Two active secrets; synced clocks |
| Provider does not re-sign retries | `401` on retries | Events lost after tolerance window | Contract and test (T16) |
| Hostile or oversized payloads | `413`, size histogram | Rejected early | Size limit; WAF if needed |

---

## 10. Security

| Area | Design |
|---|---|
| Transport | HTTPS only on the ALB with an ACM certificate. |
| Authentication | Per-source HMAC over `timestamp.eventId.body`, constant-time comparison (`crypto.timingSafeEqual`), timestamp tolerance ([5.2](#52-authentication-contract)). |
| Secrets | Secrets Manager, read **at runtime by the app** (through the `secretsmanager` interface endpoint) and cached in memory with a short TTL [Proposal]; never in images or repos; two active secrets per source for rotation. Reading at runtime lets a rotation take effect without restarting tasks. (Secrets that ECS injects as environment variables are fetched once at task start by the *execution* role instead.) |
| Network | ALB is the only public entry; tasks in private subnets with no internet route ([3.2](#32-network-and-private-connectivity)); task security group allows inbound only from the ALB. |
| IAM (task role) | **S3:** `s3:PutObject` on `arn:aws:s3:::<bucket>/events/*` only; no `s3:GetObject`, no `s3:DeleteObject` (`If-None-Match` needs only `PutObject` [AWS docs]). **Secrets:** `secretsmanager:GetSecretValue` on the specific per-source secret ARNs only (a name-prefix pattern such as `arn:aws:secretsmanager:<region>:<account>:secret:webhook/*` is the broadest acceptable scope), required because the app retrieves secrets at runtime. Add `kms:Decrypt` on the key only if the secrets use a customer-managed KMS key (AWS's ECS examples pair the two). Nothing else. |
| IAM (task execution role) | Separate role used by the ECS agent for ECR image pulls and CloudWatch Logs. It is not the application's identity: application code uses the task role [AWS docs: [ECS task execution role](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task_execution_IAM_role.html)]. It would need `secretsmanager:GetSecretValue` only if secrets were injected by ECS instead. |
| Bucket | Block Public Access; bucket policy can require conditional writes ([AWS docs: enforce conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html); use that page for exact syntax); consider restricting to the VPC endpoint and denying non-TLS. Restrict and alert on lifecycle-configuration changes ([9.3](#93-retention-and-deletion-limits)). |
| Encryption at rest | S3 applies SSE-S3 by default [AWS docs: PutObject]. Use SSE-KMS only if required; then evaluate Bucket Keys and KMS request cost first ([Unverified], not calculated). |
| Containers | Minimal base image, non-root user, ECR image scanning [Proposal]. |
| Data handling | Payloads may contain personal data. Never log bodies. Agree retention and access with the data owner. |

---

## 11. Monitoring and alerting

- **Metrics:** ALB request count, target 5xx, target response time, healthy and unhealthy host counts, `PeakLCUs`/`ConsumedLCUs`; ECS CPU and memory. [Unverified] Confirm exact metric names in CloudWatch documentation.
- **App metrics** (Embedded Metric Format, [Unverified]): `received`, `stored`, `duplicate`, `s3_error`, `s3_throttled`, `signature_failed`, `rejected_size`, S3 `PutObject` latency.
- **Logs:** structured JSON; errors plus a small sample (source, event-ID hash, result). **Never log bodies.**

| Alarm | Why |
|---|---|
| Target 5xx rate, p99 latency | Customer-visible failure, overload or S3 slowness (thresholds after T7/T8) |
| Healthy hosts below 9, or zero in any AZ | AZ or deployment problem |
| Unhealthy host count above zero for several minutes | Health-check or startup problem |
| Tasks at autoscaling maximum | Capacity cap |
| S3 `403` above zero | Permission or policy break |
| Elevated `503 Slow Down` | Scale-up in progress |
| `401` spike | Secret rotation, attack, or providers not re-signing retries |
| Request count drops sharply | Senders cannot reach us |
| Lifecycle or bucket-policy change | Deletion and dedupe-window risk |

Service-level objectives are **not** proposed numerically because the latency target is unknown.

---

## 12. Cost

### 12.1 Pricing assumptions (A11)

All prices are USD **on-demand list prices for `us-east-1` (N. Virginia), used only as a reference Region**. If deployed elsewhere, re-price every line; the formulas do not change. Use the AWS Pricing Calculator for the final estimate. See [12.5](#125-what-these-calculations-exclude) for what the calculations exclude.

| Input | Value | Source status |
|---|---|---|
| S3 Standard `PUT/COPY/POST/LIST` | $0.005 per 1,000 | [Unverified] Consistent across several third-party reproductions of the AWS price list; the aws.amazon.com page was not read directly. |
| S3 Standard storage, first 50 TB | $0.023 per GB-month | [Unverified] Same. |
| S3 Standard-IA transition | $0.01 per 1,000 | [AWS docs: S3 pricing] |
| NAT gateway | $0.045 per hour, $0.045 per GB processed | [AWS docs: [VPC pricing](https://aws.amazon.com/vpc/pricing/)] |
| Interface endpoint data processing | $0.01 per GB (first 1 PB) | [AWS docs: [PrivateLink pricing](https://aws.amazon.com/privatelink/pricing/)] |
| Interface endpoint hourly | $0.01 per endpoint per AZ-hour | [Unverified] AWS bills per AZ-hour; this rate comes from a third-party article and an AWS example that lists $0.01 per endpoint network interface per hour. |
| SQS standard requests | $0.40 per million | [Unverified] Third-party; see [9.5](#95-optional-hardening-sqs-write-buffer-not-in-baseline). |
| Fargate, ALB hours/LCU, CloudWatch, data transfer | **Not priced here** | Use the Pricing Calculator with the task counts in [7.4](#74-compute-depends-on-placeholder-a6). |

### 12.2 S3 request and storage cost

- **`PUT` cost** = incoming requests x price: 200,000,000 / 1,000 x $0.005 = **$1,000/day** (about $30,000 per 30 days). This is a floor that excludes internal retries ([12.5](#125-what-these-calculations-exclude)). Independent of `f` because duplicate requests are billed ([9.2](#92-sdk-behavior-and-duplicate-billing)); `503` responses are not.
- **Storage** (`f = 0`, 30-day retention): 30,000 GB x $0.023 = about **$690/month** at steady state, small beside the request cost.
- **Event-size sensitivity** (the largest unknown):

| Average event size | Events/day (10^12 B / size) | `PUT` cost/day |
|---|---|---|
| 1 KB | 1,000,000,000 | $5,000 |
| 5 KB (A2, design assumption) | 200,000,000 | **$1,000** |
| 20 KB | 50,000,000 | $250 |
| 50 KB | 20,000,000 | $100 |

- **ALB:** the processed-bytes dimension alone is 1 GB per hour per LCU [AWS docs: ELB pricing]: about 42 LCU at average (11.6 MB/s) and 208 LCU at peak. [Unverified] Other LCU dimensions, especially new connections per second if senders do not reuse connections, may dominate; see the ELB pricing page.

### 12.3 Private-connectivity cost

| Option | Fixed monthly (730 h) | Variable |
|---|---|---|
| **Chosen:** 4 interface endpoints x 3 AZs | 4 x 3 x $0.01 x 730 = **$87.60** | $0.01/GB through the endpoints (image pulls, logs, secrets); S3 traffic uses the free gateway endpoint |
| Alternative: 3 NAT gateways | 3 x $0.045 x 730 = **$98.55** | $0.045/GB through NAT |

The two are similar and small compared with request cost, so the endpoint option was chosen to remove the internet egress path. Log volume through the `logs` endpoint depends on log sampling and is not estimated.

### 12.4 Cost traps

- Do not lifecycle-transition per-event objects ([9.3](#93-retention-and-deletion-limits)).
- Do not log every event or any body.
- Keep S3 traffic on the gateway endpoint.

### 12.5 What these calculations exclude

The figures in this section are **a baseline estimate, not a bill**. They leave out:

**Additional billable internal retries.** The `PUT` figure counts one request per incoming request. Billed requests can be higher because of retries the service makes itself:

- Application-level retries after `409` (a `4XX`, generally billed).
- Ambiguous timeouts: if S3 stored the object but the response was lost, the retry is a second billed request (the `412`).
- SDK retries that end in a billed `200` or `4XX`. Retries after `5XX` responses (including `503 Slow Down`) are not billed [AWS docs: [billing for error responses](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ErrorCodeBilling.html)].
- Writer retries and the extra requests of the optional SQS tier ([9.5](#95-optional-hardening-sqs-write-buffer-not-in-baseline)).

As a formula: billed `PUT` requests = incoming x (1 + r), where `r` is the internal retry rate that ends in a billed response. `r` is unknown; as an illustration only, r = 1% would add about $10/day at the $0.005 per 1,000 price. Measure `r` in T8 and T13.

**Some infrastructure charges.** Not estimated: Fargate vCPU and memory; ALB hourly charge and LCUs; CloudWatch Logs ingestion and storage, custom metrics and alarms; Secrets Manager (per secret and per API call; runtime retrieval is cached, but pricing was not checked); KMS if used; data transfer (including between AZs and to the internet); ECR storage; S3 request metrics or inventory if enabled; AWS WAF if added; taxes and support plans. Lifecycle expiration billing was not checked. Use the AWS Pricing Calculator for the full estimate once T7 and T8 provide real task counts and retry rates.

### 12.6 What batching would save (future)

Packing 1,000 events per object cuts `PUT`s from 200,000,000 to 200,000 per day, about $1/day at $0.005 per 1,000 (`PUT` charges only). Cost and risks in [13.3](#133-future-optimization-batching).

---

## 13. Technology choices and trade-offs

### 13.1 Stack

| Technology | Fit | Trade-off |
|---|---|---|
| Node.js + Express | Per the brief. I/O-bound work suits the event loop. | CPU work (TLS, HMAC, JSON validation) is single-threaded per process; scale by adding tasks. Whether Express is a bottleneck is **unmeasured**. |
| ECS Fargate | No servers to patch; scales by task count. | vCPU quota and task start time need planning. [Unverified] No price comparison with EC2 was done. |
| ALB | L7 routing, health checks, ACM, cross-zone on. | Hourly plus LCU cost; may need capacity reservation. |
| S3 Standard | Durable, strongly consistent, conditional writes. | Per-request cost dominates at small sizes; no ordering. |
| Docker, CloudWatch | Reproducible images; native monitoring. | Image hygiene; log cost. |

### 13.2 Are SQS, Redis or DynamoDB necessary?

**Not for the baseline.**

| Service | Verdict | Reasoning |
|---|---|---|
| SQS | Optional hardening, not required | Detailed in [9.5](#95-optional-hardening-sqs-write-buffer-not-in-baseline). FIFO queue deduplication covers only a 5-minute window [AWS docs: [SQS exactly-once](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-exactly-once-processing.html)], so it cannot replace the S3 check anyway. |
| Redis (ElastiCache) | Not needed | Another stateful service to run. Its dedupe state must be as durable as the data: a lost key allows a duplicate, and a key recorded *before* the data is stored can lose the event permanently. [Unverified] ElastiCache failover behavior was not checked. |
| DynamoDB | Not needed now | A conditional `PutItem` with `attribute_not_exists` is the standard dedupe primitive [AWS docs: [condition expressions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.ConditionExpressions.html)], but S3 provides the same primitive on the object itself. Justified with batching or per-event status tracking. |

### 13.3 Future optimization: batching

Packing many events per object cuts `PUT` cost by orders of magnitude ([12.6](#126-what-batching-would-save-future)). It is **not** designed here: the acknowledgement no longer means "my own object exists", dedupe needs a separate store (where DynamoDB becomes justified), and a dual-write hazard appears: recording the dedupe key before the batch is durable loses the event if a crash intervenes. A pragmatic pattern is at-least-once writes at ingest with duplicate removal in a downstream compaction job. [Unverified] Firehose and similar services were not evaluated. Trigger: `PUT` cost becomes the unacceptable dominant line **and** downstream consumers accept batched objects.

---

## 14. Testing strategy

> **No test has been run.** Pass criteria are proposals; tool names are examples only.

| ID | Test | Pass criteria | Status |
|---|---|---|---|
| T1 | Unit: key derivation, signature (valid, tampered, stale, wrong secret), size limit, response mapping for `200/412/409/503` with a mocked S3 | All branches covered | Not run |
| T2 | Real-S3 idempotency: repeated sequential sends to a test bucket; confirm the pinned SDK sends `IfNoneMatch`, and record the `412` error name and `$metadata.httpStatusCode` | One object; every call `200`; error shape documented | Not run |
| T3 | **Concurrency:** hundreds of identical requests in parallel from several client processes | Exactly one object; every response `200`; no `5xx` | Not run |
| T4 | Ack-after-durable: kill tasks and deny `PutObject` during calls | No `2xx` for an event not in S3 | Not run |
| T5 | Same ID, different body | First body kept (R3) | Not run |
| T6 | **Event ID tampering:** change `X-Event-Id` with the original signature | `401`; no object created (S1, R5) | Not run |
| T7 | **Load, average:** hold average rate on staging | Real per-task throughput (replaces A6), S3 latency (replaces A5), in-flight writes per task and SDK socket queueing at the chosen `maxSockets` | Not run |
| T8 | **Load, 5x burst:** ramp at several speeds | Error rate, p99, scale-out time, `503 Slow Down` frequency, socket queueing and internal retry rate `r` recorded | Not run |
| T9 | Soak at peak for hours | No memory growth, stable latency | Not run |
| T10 | **AZ drill:** stop all tasks in one AZ under load | Within agreed error budget; capacity recovers; per-task connection limit does not become the bottleneck | Not run |
| T11 | Graceful shutdown: deploy and scale in under load; check keep-alive vs ALB idle timeout | No dropped in-flight requests, no stray `502`s | Not run |
| T12 | Quota check: Fargate vCPU quota and launch limits cover the maximum | Quota at or above 50 vCPU | Not run |
| T13 | **Duplicate billing:** send N duplicates to a test bucket and compare billed request counts (Cost Explorer or S3 metrics) | Confirms whether `412` is billed (assumed yes) | Not run |
| T14 | **Lifecycle:** apply expiration plus `all_storage_classes_128K` on staging; confirm 5 KB objects do not transition; confirm expired IDs are re-accepted; if Object Lock is adopted, retest dedupe | Matches [9.3](#93-retention-and-deletion-limits) | Not run |
| T15 | **Health check:** deny S3 access; confirm `/healthz` stays `200` and tasks are not replaced; confirm unhealthy-host alarm fires for a broken shallow check | No task churn | Not run |
| T16 | **Fresh signatures:** retry with a new timestamp (expect `200 duplicate`); retry with the original signature after the tolerance window (expect `401`, documenting the hazard); check each provider's real retry signing | Contract confirmed per provider | Not run |
| T17 | **Private networking:** launch tasks in subnets with no NAT or internet route; image pull, logs, S3 writes and runtime secret retrieval with the task role all work; a secret rotation is picked up without a restart | Tasks reach steady state | Not run |
| T18 | Failure injection: deny `PutObject` in staging | `503`s, alarms fire, no `2xx`, clean recovery | Not run |
| T19 | Security checks: image scan, IAM review (task role has only `s3:PutObject` on the events prefix and `GetSecretValue` on the source secrets; no S3 Get/Delete), bucket policy, public-access check | No findings | Not run |
| T20 | Alarm test: trigger each alarm | Notifications received | Not run |
| T21 | *Only if SQS is adopted:* outage drill (deny S3, confirm backlog accrues and drains); inject `SendMessageBatch` entry failures (only failed requests get `503`); inject S3 `409`/`503`/timeouts (message not deleted); inject `DeleteMessageBatch` failures; dead-letter handling; duplicate messages | No loss; no message deleted before `200`/`412`; duplicates collapse | Not run |

Results of T7/T8 must be fed back into sections 7, 8 and 12; until then those sections are estimates.

---

## 15. Revision notes and known limitations

| # | Item | Change in this revision |
|---|---|---|
| 1 | ALB health checks | Corrected rationale: ALB fails open, and ECS replaces tasks marked unhealthy, so a deep check causes churn rather than protection ([5.1](#51-endpoints)). |
| 2 | Event ID and retries | Event ID is signed; every retry re-signed; hazard and test added ([5.2](#52-authentication-contract)). |
| 3 | Data-loss, deletion, retention | Exact guarantee wording; lifecycle deletion reopens dedupe; versioning and Object Lock implications ([9.3](#93-retention-and-deletion-limits), [9.4](#94-data-loss-guarantees-exact-wording)). |
| 4 | SQS buffering | Earlier claim corrected; benefits, limits and cost documented as an optional hardening step ([9.5](#95-optional-hardening-sqs-write-buffer-not-in-baseline)). |
| 5 | Lifecycle 128 KB default | The "$2,000/day trap" applies only when the default is overridden ([9.3](#93-retention-and-deletion-limits)). |
| 6 | SDK and billing | `IfNoneMatch` verified in SDK v3 type definitions; retry behavior documented; duplicates assumed billed ([9.2](#92-sdk-behavior-and-duplicate-billing)). |
| 7 | Private connectivity and Region | Endpoints chosen over NAT; `us-east-1` reference prices ([3.2](#32-network-and-private-connectivity), [12](#12-cost)). |
| 8 | Unique vs duplicate volume | Incoming and unique volume separated ([7.1](#71-incoming-vs-unique-volume)). |

### Pre-submission corrections (revision 2.1)

| # | Section | Change |
|---|---|---|
| 1 | [10](#10-security) | Task role now includes `secretsmanager:GetSecretValue` (scoped to source secrets) for runtime secret retrieval; execution role clarified. |
| 2 | [7.3](#73-concurrent-s3-writes-littles-law-in-flight--rate-x-latency) | SDK default of 50 sockets per origin documented, with the peak, AZ-loss and slow-S3 cases where it is exceeded; tuning and tests added. |
| 3 | [9.5](#95-optional-hardening-sqs-write-buffer-not-in-baseline) | SQS option: delete only after `200`/`412`; per-entry batch failures checked on send and delete. |
| 4 | [6.1](#61-the-key) | Stable event ID is required; body-hash fallback removed because it can discard legitimate identical events. |
| 5 | [2](#2-requirements-and-assumptions) | 5 KB average and 5x peak labeled as my design assumptions, not company requirements. |
| 6 | [12.5](#125-what-these-calculations-exclude) | Cost exclusions stated: internal billable retries and several infrastructure charges. |

**Carried forward from revision 1:** `409` means a conflicting operation (retry), not two identical writes racing; hash prefixes are not required for S3 performance; same-ID-different-body is not detected by default; default Fargate vCPU quota is 6; `ALBRequestCountPerTarget` is per minute.

**Known limitations.** No ordering. Durability depends on sender retries (or the optional queue). Single Region. Same-ID-different-body is dropped silently. Dedupe window ends when objects expire. Every figure that depends on A5, A6 or the [Unverified] prices is an estimate until measured.

---

## 16. Verification status and references

### 16.1 Checked against AWS documentation

| Topic | Source |
|---|---|
| Conditional writes: `If-None-Match`, `412`, first-to-finish wins, `409`, versioning, permissions | [Conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html); [PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html); [Enforce conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html) |
| Request rates, `503 Slow Down`, naming | [S3 performance](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html); [re:Post article](https://aws.amazon.com/premiumsupport/knowledge-center/s3-object-key-naming-pattern) |
| Consistency, availability, durability, 3+ AZs | [S3 FAQs](https://aws.amazon.com/s3/faqs); [Storage classes](https://aws.amazon.com/s3/storage-classes/) |
| Billing of `4XX`/`5XX` responses | [Billing for S3 error responses](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ErrorCodeBilling.html) |
| Lifecycle 128 KB default and `TransitionDefaultMinimumObjectSize` | [What's New, Sep 2024](https://aws.amazon.com/about-aws/whats-new/2024/09/amazon-s3-default-minimum-object-size-lifecycle-transition-rules); [API reference](https://docs.aws.amazon.com/boto3/latest/reference/services/s3/bucketlifecycleconfiguration/transition_default_minimum_object_size.html) |
| Object Lock and versioning | [Object Lock management](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-managing.html); [Object Lock overview](https://docs.aws.amazon.com/AmazonS3/latest/dev/object-lock-overview.html) |
| SDK v3: `IfNoneMatch`, retries | [client-s3 type definitions v3.823.0](https://app.unpkg.com/@aws-sdk/client-s3@3.823.0/files/dist-types/commands/PutObjectCommand.d.ts); [SDK retry behavior](https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html); [util-retry](https://npmjs.com/package/@aws-sdk/util-retry) |
| ALB health checks and fail-open | [Health checks](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/target-group-health-checks.html); [Health thresholds blog](https://aws.amazon.com/blogs/networking-and-content-delivery/using-load-balancer-target-group-health-thresholds-to-improve-availability) |
| ECS replacing unhealthy tasks, grace period | [Knowledge Center](https://aws.amazon.com/premiumsupport/knowledge-center/elb-ecs-tasks-improperly-replaced/); [`healthCheckGracePeriodSeconds`](https://docs.aws.amazon.com/sdk-for-kotlin/api/latest/ecs/aws.sdk.kotlin.services.ecs.model/-create-service-request/health-check-grace-period-seconds.html) |
| VPC endpoints for ECS, ECR, logs; gateway endpoints | [ECS endpoints](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/vpc-endpoints.html); [ECR endpoints](https://docs.aws.amazon.com/AmazonECR/latest/userguide/vpc-endpoints.html); [S3 gateway endpoints](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html); [Architecture blog](https://aws.amazon.com/blogs/architecture/choosing-your-vpc-endpoint-strategy-for-amazon-s3) |
| NAT and PrivateLink pricing | [VPC pricing](https://aws.amazon.com/vpc/pricing/); [PrivateLink pricing](https://aws.amazon.com/privatelink/pricing/) |
| SQS retention, size, batching, billing, at-least-once, FIFO dedupe window | [SQS quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html); [What is SQS](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/Welcome.html); [SQS pricing](https://aws.amazon.com/sqs/pricing/); [FIFO exactly-once](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-exactly-once-processing.html) |
| SDK socket default | [Configure maxSockets in Node.js](https://docs.aws.amazon.com/sdk-for-javascript/v3/developer-guide/node-configuring-maxsockets.html) |
| SQS batch results, dead-letter queues | [DeleteMessageBatch](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_DeleteMessageBatch.html); [SQS message operations](https://docs.aws.amazon.com/sdk-for-python/v1/guide/sqs-message-operations.html); [SQS details](https://aws.amazon.com/sqs/details) |
| Task role vs task execution role, Secrets Manager permission | [ECS task execution role](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task_execution_IAM_role.html) |
| DynamoDB conditional put | [Condition expressions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.ConditionExpressions.html) |
| ECS auto scaling; Fargate quotas and launch rates | [ECS target tracking](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/service-autoscaling-targettracking.html); [Application Auto Scaling API](https://docs.aws.amazon.com/autoscaling/application/APIReference/API_TargetTrackingScalingPolicyConfiguration.html); [Fargate throttling](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/throttling.html); [ECS quotas (China mirror)](https://docs.amazonaws.cn/en_us/AmazonECS/latest/userguide/service-quotas.html) |
| Shutdown behavior, `stopTimeout`, deregistration delay, LCU reservation | [Graceful shutdowns](https://aws.amazon.com/blogs/containers/graceful-shutdowns-with-ecs/); [Fargate Spot best practices](https://docs.aws.amazon.com/AmazonECS/latest/bestpracticesguide/ec2-and-fargate-spot.html); [Target group attributes](https://docs.aws.amazon.com/elasticloadbalancing/latest/APIReference/API_TargetGroupAttribute.html); [Capacity reservations](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/capacity-unit-reservation.html) |

### 16.2 Not verified

- `us-east-1` S3 request and storage prices, interface-endpoint hourly rate and SQS request price (third-party sources only).
- Whether `412 PreconditionFailed` is billed (full exception table not reviewed).
- Exact `412` error name and shape in SDK v3; SDK versions before 3.823.0.
- Secrets Manager pricing and the right cache TTL; whether the writer or SDK treats `409` as retryable in your pinned version.
- Whether the SDK retries `409` (status lists suggest not).
- CloudWatch pricing and Embedded Metric Format; exact ALB metric names; ALB LCU dimensions other than processed bytes; WAF and KMS costs; Fargate and ALB prices.
- Node keep-alive versus ALB idle timeout behavior.
- ECS scheduler AZ-spreading behavior.
- ElastiCache failover; Firehose and other batching services.
- `If-None-Match` on objects transitioned to archive classes; lifecycle expiration billing.
- Whether each webhook provider re-signs retries.

### 16.3 Third-party

- [Hookdeck: verifying Stripe webhooks](https://hookdeck.com/webhooks/stripe/verify), used only as an example of the timestamp-plus-raw-body HMAC pattern.
- Third-party pricing summaries (for example [CloudRoute S3 pricing](https://www.cloudroutehq.com/aws/s3-pricing), [AWS Fundamentals SQS pricing](https://awsfundamentals.com/blog/sqs-pricing), [AWS Builder Center article on NAT and endpoints](https://builder.aws.com/content/3M04eobH1w3hlnu24ufyGlsAhkk/why-just-add-a-nat-gateway-is-the-most-expensive-vpc-mistake-on-aws-and-how-to-architect-around-it)) were used only for the values marked [Unverified] in [12.1](#121-pricing-assumptions-a11).
