// Chapter text is plain prose. Each @ reference opens the matching lines in the release snapshot.
const manuscript = `
# Foundations
>overview|Overview|book-open|The life of a webhook
Follow a ₹500 payment through Relay, from the first database commit to the moment a merchant can safely fulfil an order.
!trace
## What happens after you pay?
Imagine you just paid ₹500 for dinner. Razorpay has recorded the payment. Swiggy still shows “Waiting for payment”. Somewhere between those screens a message has to cross a network, reach the right merchant and survive a crash.
A **webhook** is an HTTP request sent when something happens. Instead of asking every second whether you paid, the merchant gives the sender an endpoint. Relay is the service in the middle that remembers which notifications it owes and tries to deliver them. Razorpay and Swiggy are stand-ins for the synthetic producer and receiver in this guide.
Why put a service here? If the checkout thread waits for every receiver, a slow accounting backend can delay dinner. If the thread starts a background task and exits before it sends, the notification can vanish. Relay moves the handoff into a durable PostgreSQL transaction.
## Three facts, three witnesses
|Question|Evidence|What remains uncertain
|Was the event accepted?|Relay commits E1 and its obligations, then returns 202.|Has any worker sent it?
|Was delivery acknowledged?|Relay records a final 2xx for the current attempt.|What business action did that response represent?
|Was the payment applied?|The merchant commits its own effect.|Did the HTTP reply reach Relay?
These can disagree. In the recorded payment lab **36 deliveries were acknowledged but 37 effects existed**. A merchant could commit a payment, then lose every reply. Relay eventually ran out of attempts. The merchant’s database still held a valid payment.
@benchmarks/v1-v2-local.json|1|12|Check the recorded payment run
## Take the controls
Play the trace again with the first reply dropped. Watch the event ID stay fixed across two HTTP arrivals. Then try the crash lab, where two identical-looking Relay records hide different outcomes at the merchant.
!shortcuts
The learning path follows the finished V7 core on schema 6. Earlier milestones explain why each mechanism appeared. Code links open an offline copy of this checkout. Mark lessons complete as you go, bookmark difficult ones, or press / to jump to a topic.
?Razorpay saw a timeout. Swiggy shows a paid order. Can both be right?|Yes. Relay may have committed and dispatched before the API reply arrived. Repeat the original submission with its original key and bytes, then inspect the merchant’s independent effect.|Which record would you ask each team to show you?
>architecture|System architecture|network|Three databases, one payment
Build the system from its failure boundaries. Start with the simplest design that could lose a notification.
## The gap between two writes
Razorpay could commit the payment and then call Swiggy. Kill that process between those operations. The customer has paid, yet no surviving record says a notification is owed. Reversing the order lets Swiggy act on a payment that later rolls back.
A **transactional outbox** fixes the local gap. The producer saves a payment and the intent to publish in the same database transaction. A separate publisher reads committed intents. If Relay is down, the row survives. The producer still needs that row even though Relay itself is durable. Relay has no way to discover a payment it never saw.
!flow producer
## Where responsibility changes hands
A Razorpay publisher sends an event to the Relay API. On 202 it records the response and stops publishing this intent. The API and the worker are separate processes compiled from the same Go package. They share PostgreSQL. The worker can be stopped during acceptance and later discover the queued rows. A working worker can also drain accepted rows while the API is offline.
The third database belongs to Swiggy. Its local transaction writes an arrival and applies the business change. A lost reply can repeat the arrival. The receiver needs its own uniqueness rule to protect that change. The lab uses separate databases and users on one local PostgreSQL server. They have separate transactions but still share the host.
@cmd/relay/main.go|if role == "api" {|12|Find the process split
## Why PostgreSQL owns the queue
The event, idempotency key, exact bytes and every selected delivery must become visible together. Putting a message broker after the event insert introduces another pair of writes. A safe version needs a handoff protocol such as an outbox and a second checkpoint. Using rows as jobs gives Relay a single commit boundary, familiar constraints and a place to inspect history.
The price shows up under load. Claim queries rank candidates, lock rows and compete with writes. Schedules, reclaim scans and cleanup share the database. A database outage interrupts both acceptance and dispatch. Read the performance chapter to see where the design starts to cost time.
@docs/adr/foundation.adoc|== 001|8|Read the original design decision
## Draw it from memory
Draw a box around each local transaction. Now draw one dotted line through each HTTP arrow. At either dotted line the receiver may commit while the sender sees an error. That one exercise explains the producer key, worker lease and receiver uniqueness rule.
?Could we remove the producer outbox once Relay is durable?|Only if the producer can tolerate losing the intent between its own commit and the first successful handoff, or provides an equivalent atomic handoff. Relay cannot see inside the producer transaction.|What would happen if the HTTP call came before the payment commit?
>setup|Run Relay locally|square-terminal|Your first local delivery
Run the ordinary Go binary against two merchants. One accepts immediately. The other asks for time, applies the payment, then drops the reply.
## Choose the right environment
The shortest route in this checkout is the native Linux demo. In Arch WSL open the project root as a regular user. You need the Go toolchain from go.mod, Make, PostgreSQL 18 server and client programs, Python 3.12 with a venv, util-linux and iproute2. The isolated launcher creates user and network namespaces and brings up loopback. A system that forbids unprivileged namespaces will stop before the demo starts.
!cmd demo
The harness creates temporary credentials, databases, ports and receiver processes. It builds the ordinary binary. The two built-in captures use 2,500 USD minor units each. Our ₹500 story uses 50,000 INR minor units. The failure mechanism is identical.
@tests/scenarios/walkthrough.py|def demonstrate|18|Follow the two-merchant setup
## Read the four receipts
Merchant A acknowledges once. Merchant B returns 429 with a delay, then commits but disconnects, then recognizes the repeat and sends 204. One plus three makes four arrivals. Only two effects should exist. The last check joins the independent exports. A log line alone could survive a failed transaction.
!flow demo
## Keep a service around
For a persistent development database, run the setup below on a fresh checkout. For an existing service inspect the upgrade chapter before migrating. The Compose path uses the shared development owner. The private runbook uses narrower database roles in a network namespace.
!cmd local
The fixture walkthrough provisions a project, a recipient and an endpoint. It sets a signing root and allows a specific local port. Keep those exports available to the worker. The ordinary API defaults to 8080 and worker diagnostics to 8081. Use the current toolchain in go.mod when reading older stage notes.
@docs/stages/V1.md|umask 077|21|Open the development fixture recipe
## When a probe fails
A 200 from /livez means the web handler answered. /readyz checks schema compatibility and selected privileges for that role. If the API is ready while the worker fails, inspect the worker’s database user and grants and the migration history. Both ready can coexist with a growing backlog. Check oldest ready age and a real attempt before declaring delivery healthy.
@cmd/relay/main.go|func ready|19|Compare the two privilege probes
?The API returns 202 but the merchant has no receipt. Which three checks come first?|Read the event’s original targets, then the delivery’s state, reason and due time. Check worker readiness and ready age. Zero targets, intentional delay and an unavailable worker require different responses.|What could both probes miss?
>storage|Database schema|database|Read the database as a story
The current schema preserves three different kinds of information. Configuration says what is allowed, work says what is owed, and history says what was observed.
!schema
## Why ownership appears in so many keys
A project is the tenant. A recipient identifies a merchant within it. A logical endpoint belongs to that pair. A composite foreign key validates the entire relationship. If P1 exists and R2 exists only under P2, inserting an endpoint for (P1, R2) still fails. Two separate existence checks would miss that mismatch.
An endpoint points at its current version and every version points back at its endpoint. A deferred foreign key checks the current version at transaction commit. This allows the operator to insert both sides of a new pair in one transaction.
@migrations/00002_engine.sql|CREATE TABLE endpoints|13|Trace the circular foreign key
## A fact and an obligation change at different speeds
The immutable event contains the type, fingerprint, idempotency key and routing decision. Its exact encoded bytes live in payloads. At admission there is one payload. Once eligible for cleanup it can disappear while the event still answers a replay. Earlier V1 code used events.body. Querying that old column on schema 6 fails.
Each delivery stores its own endpoint and pinned version. It can change state many times. The terminal trigger prevents a subsequent update once a run ends. A partial unique index permits only one active run per event and endpoint, while prior runs remain inspectable. Attempts are immutable allocations. An observation can arrive long after its attempt loses ownership.
@migrations/00004_lifecycle.sql|CREATE UNIQUE INDEX original_target|14|See how active siblings are excluded
## Read the migration sequence
|Schema|Why it changed
|1|Projects anchor ownership. Goose tracks applied migrations.
|2|Publisher credentials, recipients, versioned destinations and a single-target engine.
|3|Persistent grant order, work class and a view of leased reservations.
|4|Payload separation, terminal history, recovery lineage, signing revocation and audit.
|5|Subscriptions, exclusions and a view that reconstructs the original receipt.
|6|Immutable attempt eligibility time for honest queue-delay measurement.
Goose embeds the SQL migrations in the binary and runs pending changes under a migration lock. Go uses pgx through database/sql with explicit queries. That lets you see the transaction boundaries directly. V7 adds measurements on schema 6.
!cmd sql
?Why keep a delivery row after its payload is gone?|The identity and original routing receipt can still answer a producer retry. A terminal row also explains past work. Payload expiry closes the window for new sends even before physical removal.|How can an event have zero deliveries and still be valid?
# Delivery engine
>outbox|Producer outbox|inbox|The first crash window
Rohit’s account shows a ₹500 payment. Kill the producer before it publishes. Which row tells the next process what to do?
## Capture once, publish later
The demo producer creates a payment UUID and a separate outbox UUID. It validates a positive integer amount in minor units and a three-letter currency. It serializes payment.captured once, including the merchant ID, payment ID, amount, currency, type, schema version and occurrence time. The outbox stores the bytes as well as the chosen endpoint. A null endpoint selects subscriptions.
@demo/producer.py|def capture|18|Locate both writes inside one database context
If the process dies before commit, neither new row survives. If it dies just after commit, a future publishing pass finds the intent. The checkout request does not have to keep an HTTP connection open while a merchant is down.
## Why mark a row ambiguous before sending?
A publisher process has no atomic way to send bytes to Relay and save a response in its own database. It records uncertainty first. The next pass can safely repeat the original key and bytes whether the process died before sending or after receiving a reply.
A session-level advisory lock serializes these bounded passes without keeping a transaction open during HTTP. A pass picks at most 32 due rows. A scheduler must invoke it repeatedly. A one-second due offset in the demo controls another pass. The client treats 400, 404, 409 and 413 as invalid. Unresolved work older than seven days moves to review.
@demo/producer.py|def publish|27|Trace the ambiguous state through the POST
## The five identities on a successful send
|Identity|Who owns it|When it changes
|Payment pay_123|Producer|New payment
|Outbox key K1|Producer|New intent to publish
|Event E1|Relay|New acceptance under a fresh or forgotten key
|Delivery D1|Relay|Each original target or operator recovery run
|Attempt A1|Worker|Every allocation, even one that crashes before sending
Suppose the business accidentally creates two outbox entries for one payment. Relay sees different keys and may accept two events. The demo receiver’s payment uniqueness rule is the final protection for this capture domain. In a domain permitting several partial captures, each capture would need its own durable identity.
?Why save serialized bytes in the outbox?|Recreating JSON on retry can change field order, timestamps or whitespace. The fingerprint is byte-sensitive. Sending the saved bytes makes a lost response safely repeatable.|Why does the payment ID have a longer useful lifetime than the Relay event ID?
>admission|Event admission|send|What earns a 202?
A producer can forget its publishing task only after Relay commits the complete handoff. Follow one request through the checks that make that promise possible.
!flow admission
## Establish who is calling
The API routes an explicit POST to ^/v1/recipients/{recipient}/endpoints/{endpoint}/events^. Its outer middleware measures admission. The authorization layer sets a four-second request context, extracts a bearer token of the form keyUUID.secret and checks schema compatibility. PostgreSQL supplies an active verifier and project. A constant-time comparison checks the SHA-256 digest of the random secret. The client never selects its own project.
The handler canonicalizes UUIDs and checks a nonempty idempotency key of up to 256 bytes without NUL. It bounds incoming bytes at 128 KiB before parsing, validates type, schema version, timestamp and object-shaped data, and rejects a nonempty publisher-supplied event ID. The merchant validates what the payment means. Relay handles many event types.
@cmd/relay/api.go|func (e *engine) authorized|25|See identity derived from the key
## The transaction that decides
After computing the fingerprint, the API takes PostgreSQL transaction advisory lock 731426. Under READ COMMITTED the later usage query sees work committed by a previous holder. Ownership is checked before looking up a stored receipt. An unknown or foreign target yields 404. A matching replay can return immediately. A key mismatch gives 409.
Only new work resolves destinations. The operator uses the same lock, so a supported edit lands on one side of this snapshot. A disabled explicit target gives 409. Relay generates E1 and marshals the outbound envelope with its ID. This second representation must fit 64 KiB. It will be signed exactly as stored.
@cmd/relay/api.go|SELECT pg_advisory_xact_lock|23|Inspect the ordering of lock, scope and replay
## Avoid selling the last slot twice
Imagine two API instances see 999 of 1,000 outstanding project deliveries. Without a common decision point each could accept one. The lock serializes the usage check and write. It also holds up unrelated projects. Counting authoritative rows avoids maintaining counters that could drift after a crash, at the cost of scans under contention.
!fanout
The write uses a common table expression. The event insert returns database timestamps, a second insert stores its bytes, and a record set creates every original delivery. The API reads the receipt, commits, then sends 202. A rollback removes the group. If the commit reply goes missing, even a 503 can accompany a successful commit. The next chapter lets you resolve that ambiguity.
@cmd/relay/routing.go|WITH accepted AS|11|Read the single multi-table write
?Another API instance and yours see one slot left. What prevents two acceptances?|The transaction advisory lock orders cooperating admissions. Fresh READ COMMITTED statements after the wait see the previous insert. A unique key alone cannot enforce a quota across different event keys.|What is the cost as retained history grows?
>identity|Idempotency|key-round|A response disappears
The worst time to generate a new idempotency key is just after a timeout. The first request may already have succeeded.
!replay
## The comparison Relay actually performs
Look up the pair (project, idempotency key). Within that namespace, compare a SHA-256 digest of four fields. Each field begins with its length as an unsigned 64-bit big-endian integer. Without boundaries, “ab” followed by “c” and “a” followed by “bc” produce the same concatenation.
|Input|Reason
|The literal v1|Separates API contracts
|Canonical recipient UUID|Changing merchant changes intent
|Logical endpoint UUID or subscriptions|Switching routing modes changes the request
|Exact input bytes|The publisher can reproduce them from the outbox
@cmd/relay/api.go|func fingerprint|9|Inspect the length framing
The endpoint version, subscription matches, credential, trace ID and arrival time can change between attempts. Excluding them lets a newly authorized publisher recover the original decision even after an edit. A different project is an independent namespace. Original scope checks still apply.
## Three retries people confuse
A **publication replay** asks for the stored acceptance receipt. It can return an exhausted delivery’s original ID without waking a worker. An **automatic retry** allocates a new attempt under the same delivery. A **redrive** is an audited new delivery linked to the original event. It requires a still-usable body.
## The horizon of a promise
The old key survives payload removal. After final cleanup or a restore that loses an acceptance, the database can no longer remember that identity. A repeat could acquire a new event ID. This is why the producer stops automatic publication after seven days and the receiver also understands a business key.
@migrations/00005_subscriptions.sql|CREATE VIEW event_receipts|12|See how only original targets enter a replay
?You edited the URL, rotated the publisher credential and filled quota. What does the original request return?|With a valid credential in the same project, retained key, same selector and bytes, it returns the original receipt and Idempotent-Replay true. Replays consume no new work.|What happens if the producer reorders JSON keys?
>workers|Worker internals|server|Four slots, one queue
What is the worker holding while Swiggy takes eight seconds to answer? The answer explains how one small Go process handles several merchants.
## Concurrency without an unbounded queue
A goroutine is a unit of execution scheduled by Go. When one waits for network I/O, the runtime can run another. One goroutine per pending row would still allocate memory, connections and timers proportional to backlog. Relay starts four long-lived slot loops by default. Each claims only what it can start, waits for its outcome to be persisted or abandoned, then goes back for more.
@cmd/relay/worker.go|func (e *engine) work|23|Follow the loop from claim to dispatch
Idle slots wait a randomized 250–499 ms between checks to spread database traffic. Increasing slots reduces neither that idle delay nor a receiver’s response time. It can let other work overlap. A WaitGroup tracks when all slot loops have returned.
## Where the connections go
Each process has its own database/sql pool. MaxOpenConns is four, MaxIdleConns is two. An open transaction pins one physical connection until commit or rollback. The slot can use a different connection to complete the job. Readiness and metric scrapes also borrow connections. A connection waiting on a PostgreSQL lock is still occupied.
!pool
## Two queues that look similar
If six slots all try to claim while an external transaction holds the scheduler lock, up to four sessions in one process can wait at Postgres. Others wait inside Go. pg_stat_activity only sees the first group. Compare lock waits with the change in relay_db_pool_waits_total, a cumulative count of pool waits. If metrics themselves time out, inspect the database from a separate session.
!cmd locks
## When the process stops
SIGTERM cancels the shared context. Sleeping slots wake, active HTTP operations can end with an uncertain outcome, and slot loops stop taking new work. Completion uses a separately bounded background context so cancellation leaves a chance to save the observation. The worker waits for the tracked loops. SIGKILL skips that cleanup. The next worker needs a durable lease to tell it when to take over.
@cmd/relay/main.go|workCtx, stopWork|17|See how process shutdown joins the worker
?The worker is sending four webhooks. Why might PostgreSQL show only two idle sessions?|Claim transactions have ended and the authority queries have returned. The worker can wait on HTTP without a checked-out connection. The pool retains up to two idle sessions.|What would holding the claim transaction open do to readiness?
>claim|Locks & leases|lock-keyhole|Who owns delivery D1?
A database lock can safely choose an owner. A committed lease lets the owner release its database connection before sending HTTP.
## Claim one row safely
Take two workers and one pending row. Plain SELECT can return D1 to both. FOR UPDATE makes a conflicting locker wait. FOR UPDATE OF d SKIP LOCKED lets the query skip a busy delivery and select D2, locking only the delivery among its joined tables. D2 can finish before D1. Strict ordering would need a different contract.
@cmd/relay/fleet.go|const candidate|23|See the actual eligibility filter and ranking
## Two locks for two questions
Imagine the endpoint limit is two and one lease exists. Two workers can lock different rows while each sees spare capacity. They could create three leases. Relay first serializes the short grant decision with a single scheduler row. After acquiring it, fresh READ COMMITTED statements count current reservations. SKIP LOCKED still matters because completion and operator transactions can independently hold delivery rows.
The claim first checks schema compatibility, then takes the scheduler lock. It reclaims expired work and sweeps up to 32 rows per maintenance query, even on a pass with no eligible send. The selection filters due, budget, deadline, current policy and capacity. History fields track whose turn it was. A paused runtime transaction can be terminated by PostgreSQL after two seconds idle or five seconds total.
!flow claim
## The instant ownership changes
The UPDATE uses database clock time to start the lease after lock waits. The same statement inserts A1 with generation 1, the selected signing key reference and the delivery’s due time as eligible_at. Commit makes both visible. A crash before commit rolls them back. A crash just after leaves a reservation and no proof of any HTTP send.
@cmd/relay/fleet.go|j.generation++|14|Watch the lease and attempt commit together
Lease time is 30 seconds by default. The attempt gets ten seconds and result persistence five. The remaining margin absorbs ordinary delays. A long process pause can still outlast that margin. When another claim sees the expired row, it releases the reservation, writes an expiry observation, and makes work pending for re-evaluation. An expired lease still occupies capacity until a transaction transitions it.
?A process has been frozen for 35 seconds. Does the database show a pending row automatically?|The timestamp makes the lease reclaimable. A worker must run the reclaim transaction. Until then a still-current completion may win the row lock and finish.|Why is database clock time useful after a lock wait?
>crash|Crash recovery|history|Two crashes, identical records
At 10:00:31, D1 is leased to generation 1 and A1 has no result. Did the ₹500 notification reach Swiggy?
!crash
## Reclaim without inventing facts
After the lease expires, reclamation records an expiry with reason outcome_unknown. An unknown attempt consumes budget. Otherwise a crashing peer could generate unlimited sends. Another allocation advances generation to 2. It keeps the event ID and creates a fresh attempt ID. Swiggy can recognize the repeat.
@cmd/relay/fleet.go|const reclaim|12|Read the bounded reclaim and expiry insert
## The old worker wakes up
Imagine worker A has an old 503 and B just recorded a 204. A stale write that put D1 back to pending would undo a success. Relay fences each transition by locking D1 and checking both leased state and generation. The old observation can be useful as evidence, so it is kept with late=true. It cannot release B’s reservation.
The opposite ordering matters too. A can finish after its nominal expiry but before B reclaims it. The lock winner determines the state. Time makes a row eligible for takeover. The committed transition changes ownership.
@cmd/relay/worker.go|func (e *engine) finish|19|Find the fence and unique observation insert
## Losing the database reply
If finish fails, the worker retries the **database write** about every 50 ms for up to five seconds. A result uniquely identified by (attempt, kind) is inserted once. A repeated write after an ambiguous commit has no new row to authorize another transition. If the budget runs out, the lease remains recoverable.
!cmd crash
Read the expiry and late result together. An observed 2xx may be real even when it arrives too late to move the delivery. A worker that resumes before sending must recheck its authority first.
?Can fencing guarantee a single HTTP arrival?|It controls writes to Relay. It cannot recall a transmitted request. An old request can still finish while a replacement is already authorized. The receiver needs its own deduplication boundary.|Can one attempt have both an expiry and a successful result?
>transport|Signed HTTP delivery|shield-check|Would you trust this webhook?
Swiggy receives a message saying an order is paid. It needs evidence of who produced the message, which bytes were covered and how recently it was sent.
## Trust travels in two directions
A high-entropy publisher token grants project-scoped API access. Relay stores a verifier. The outbound worker must actually generate a message authentication code, so it needs signing material. PostgreSQL holds a scoped key reference. The worker opens the corresponding file beneath its trusted project directory using directory-relative Linux opens with symlink protections. A missing or invalid signer blocks work.
@cmd/relay/transport.go|func loadSigner|31|Inspect key lookup and size checks
## Verify bytes before decoding
Relay sets Webhook-Id to E1 and Webhook-Timestamp to the Unix second of this send. The signature covers the ID, a dot, the timestamp, another dot and the exact stored body. The Standard Webhooks library signs the request. The demo merchant computes HMAC-SHA256, compares the base64 v1 signature in constant time and requires clock skew within 300 seconds. Reformatting JSON can break verification.
!sign
Freshness limits how old a signed request can be. Two arrivals inside that window can both verify. The receiver still needs its database constraint. Standard retries sign the same event and payload again at the current send time, which may be the same second.
@demo/merchant.py|message = event.encode|17|Read verification and merchant schema checks
## Where the worker is allowed to connect
The operator approves HTTPS host and port with a vetted public IP. At dial time Relay resolves the original hostname, requires the pin among its results and connects to the numeric pin. TLS verifies the hostname. A changed address can require operator review. Only explicitly listed loopback fixtures may use plaintext. A fresh transport disables connection reuse and compression, avoids environment proxies and declines redirects. These choices simplify the relationship between a grant and a POST but add connection costs.
The default ten-second request budget contains a two-second dial, three-second TLS and five-second header limit, and cannot outlive the delivery’s remaining time. A 2xx header is enough to acknowledge. Optional diagnostic capture defaults to zero, caps at 1 KiB and sanitizes bytes. A failed diagnostic read cannot undo that 2xx.
@cmd/relay/transport.go|func (r route) dial|19|Follow the approved address to connect
?A valid signature arrives twice inside five minutes. Should Swiggy apply it twice?|Verify both and record both arrivals. A unique event or business key ensures the same capture changes state once. Signature freshness and business deduplication operate on different timescales.|Why does the worker need the actual signing material?
>retry|Retries & deadlines|refresh-cw|When should we try again?
Swiggy asks for two minutes of breathing room. Holding a goroutine asleep for two minutes would waste a slot. Relay stores a future due time instead.
!retry
## Classify before scheduling
|Observation|Consequence
|Final 2xx|Acknowledge, even if reading a diagnostic excerpt later fails
|408, 429 or 5xx|Retry within budget. Parse Retry-After seconds or HTTP date.
|Redirect or other 4xx|Exhaust the run. No redirect follow.
|Network interruption|Retry with an uncertain remote effect.
|Certificate verification fails|Retry with verification still required.
|Missing signer or disabled endpoint|Block and re-evaluate under current policy.
|Destination denied|Block until policy is corrected and reviewed.
@cmd/relay/transport.go|switch {|29|Find the response classification and Retry-After parser
## How the next due time is calculated
For generation g the ceiling in seconds is min(3600, 5 × 2^(g−1)). Jitter draws between half and all of that value. Clients that fail together spread their retries out. Relay takes the later of its calculated time and a valid server minimum. An invalid header leaves a diagnostic and uses local policy. An enormous decimal delay is treated as beyond the deadline.
A retry due at or after the deadline exhausts the run. So does the sixteenth allocated attempt when another retry would be required. Each run is limited to the earlier of 24 hours from creation and seven days from original acceptance. Blocked time keeps counting.
@cmd/relay/worker.go|delay := min|20|Trace the persisted transition
## Backlog and concurrency are separate
Rescheduling releases the lease and frees a slot. The delivery is still outstanding and still consumes storage. A scheduled future due time differs from an overdue ready item even though both rows say pending. Fast polling cannot make a valid two-minute wait finish sooner.
?A 429 asks for 120 seconds, but D1 expires in 90. What should Relay do?|Stop the run when the earliest allowable retry reaches or exceeds the deadline. Clamping the wait to 90 seconds would violate the receiver’s minimum.|Which resource is released on reschedule and which remains allocated?
# End-to-end reliability
>receiver|Receiver effects|inbox|One dinner, two receipts
The receiver controls the last transaction. Changing the order of its acknowledgement and its local commit changes what the whole system can promise.
## Swiggy’s side of the contract
After authenticating the raw request, the example merchant checks the event ID, type, schema version, timezone-aware occurrence, merchant UUID, payment UUID, positive integer amount and currency. It writes an HTTP receipt. In a successful mode it inserts the payment effect in the same transaction, commits and only then returns 204.
A receipt can exist for a refusal. The test merchant records valid arrivals even in its 429, 5xx, 4xx and redirect modes. A receipt count is therefore a poor substitute for a business total.
@demo/merchant.py|INSERT INTO receipts|18|Find where a successful reply can disappear
## Why two uniqueness rules?
The same E1 arrives after a lost response. A primary key on (merchant, event) protects the result. Now restore Relay from a dump taken before E1 existed. The producer may publish again and get E2. An additional unique index on (merchant, payment) recognizes the underlying capture. The merchant compares existing details and returns 409 if payment, amount or currency disagree.
!flow restore
This rule assumes one capture per payment in this example. A workflow permitting multiple partial captures would need its own capture identity. Fulfilment and accounting are deliberately independent projections, each with its own database. Both may legitimately process E1 once.
## The next boundary
Suppose the receiver commits its row and then calls a courier. A crash can lose the courier request. An outbox beside the effect can preserve that intent. A downstream service may still need an idempotency key. Every additional independent commit deserves its own failure analysis.
@docs/receiver.adoc|== Verify|20|Read the receiver integration example
?After restore a new event ID refers to an already captured payment. How should the demo merchant respond?|Compare the existing capture under merchant and payment. Matching details let it acknowledge without another effect. Conflicts return 409 for investigation.|When would payment-level uniqueness be too coarse?
>evidence|Reconciliation|list-checks|Account for every payment
A green dashboard can coexist with a missing merchant effect. Build an independent account of what happened after the cohort drains.
## Ask all three witnesses
The producer exports intent and the response it recorded. Relay exports original event receipts and delivery detail over its authenticated API. The merchant exports receipts and effects for each independent endpoint. The Python reconciler consumes those files and API responses without needing Relay database credentials.
!flow evidence
The comparisons run both ways. Start at the input to detect omissions. Start at the output to catch unexpected event identities, extra recipients and effects. Compare merchant, payment, amount and currency. Check that observed history can account for arrivals. A missing effect for an acknowledged success demands an explanation. An exhausted timeout can coexist with a committed effect.
@demo/reconcile.py|def check|27|Read the reconciliation logic
## Read a real failure cohort
|Recorded V2 fact|Count|Interpretation
|Intents|41|The producer’s source population
|Acknowledged / exhausted|36 / 5|Every obligation ended
|Receipts / duplicate arrivals|51 / 10|Repeated HTTP is visible
|Effects|37|One more than acknowledged
|Discrepancies|0|The independent evidence fits the allowed outcomes
A negative control removes an effect from the export and expects verification to fail. This tests the checker. Empty output from a checker that never compared the affected identity would mean little.
## Two tools with similar names
The operator’s reconcile command derives **local resource usage** from Relay rows. It detects missing current attempts and groups above configured limits. The demo reconciler checks **business outcomes across components**. Only the latter has independent evidence of a merchant commit. A live, changing collection can yield inconsistent pages, so compare a drained cohort.
!cmd lab
?How can 37 effects be correct with only 36 acknowledgements?|A timeout can obscure a merchant commit. Verify event and business identity across all stores, check attempt history and account for each extra arrival. An exhausted delivery can have an effect.|Why deliberately remove a known effect from the export?
>telemetry|Observability|activity|Where did the time go?
The merchant is waiting. Decide whether to look at a trace, a queue measurement or durable delivery history.
## Start from the event
Use the publisher credential to read GET /v1/events/{id}. Check disposition, original targets, current run IDs and counts. Then inspect GET /v1/deliveries/{id} for pinned and current versions, due time, reason, generation, deadline, source, attempts and observations. A result bearing late=true describes an old owner.
Event export pages contain up to 100 original receipts. The delivery list and audit pages hold 50 records. Attempt history pages hold 16 generations. Use the last event or delivery UUID, numeric audit ID or generation as the corresponding after cursor. UUID ordering is for stable pagination, not chronology.
@cmd/relay/api.go|const deliveryView|17|Inspect the response fields and redrive eligibility
## Metrics answer population questions
Prometheus scrapes private /metrics endpoints. relay_work distinguishes ready, scheduled, leased and blocked work. relay_oldest_seconds measures age since acceptance for each group. To ask “how overdue?” compare the current time to due in SQL. Check pool waits alongside claim times and ready age. relay_goroutines includes runtime and scrape activity beyond delivery slots.
!incident
## Follow an asynchronous trace
Look up the delivery ID in the structured attempt log and copy its trace_id into Grafana Explore with Tempo. The acceptance span starts a fresh trace. Relay stores its trace context with the event. Dispatch starts a second trace linked to the first because a job can wake up hours later. Incoming propagation and baggage stay outside the merchant request.
Batching limits the queue to 128 spans, exports up to 32 at a time and limits export duration to one second. A disconnected Collector can lose evidence. Durable observations and merchant exports still determine the outcome.
@cmd/relay/telemetry.go|func startAcceptance|16|Follow acceptance context into the linked dispatch
!cmd observe
?A dashboard shows hundreds of pending deliveries. Is dispatch behind?|Separate ready work from future retries, check oldest overdue time and last grants, then inspect worker readiness, reservations and pool waits. A scheduled Retry-After may be intentional.|Why do traces alone fail as a reconciliation ledger?
# Operating at scale
>fleet|Fair scheduling|git-branch|When one merchant is slow
Swiggy has thousands of failed deliveries. A new Zomato payment arrives. Who gets the next slot, and what does that choice cost?
## Put limits in the right place
Four local slots limit execution in one worker. Adding workers multiplies that capacity. The fleet needs shared limits because an endpoint can be overloaded by several individually well-behaved processes. A reservation is a leased delivery with its current generation. The reservations view derives these from rows, including expired leases until reclaimed.
|Default scope|Outstanding|Retained events|Payload bytes|Active leases
|Instance|5,000|50,000|256 MiB|Local slots across processes
|Project|1,000|10,000|64 MiB|8
|Recipient|500|5,000|32 MiB|3
|Endpoint|Shared above|Shared above|Shared above|2
A separate fleet-wide ceiling permits one leased recovery by default. Quota rejection gives HTTP 429 with Retry-After 5. If storage is full, waiting five seconds alone may change nothing. Review cleanup eligibility or capacity.
## Take turns at two levels
Among eligible candidates with capacity, choose the least recently served project, then its least recently served recipient. Grant order is durable in scheduler, projects and recipients. Within a recipient, first attempts get two turns, retry gets one and recovery gets one. An empty class lends its turn. Due time and ID break ties within the chosen priority.
!turns
A blocked peer can have a registered key whose file is still absent. If an unsuccessful recheck never advanced the turn, that peer could monopolize selection. The final code advances the turn and reschedules the blocked check without allocating another attempt. Grant opportunities and actual reservations therefore have different counts.
@cmd/relay/fleet.go|Even a failed file|24|Read the starvation fix and class rotation
## Fairness has a price
In the first V7 merchant-noise trial healthy first-allocation p95 fell from 1,729.56 ms in the bounded due-order pool to 26.02 ms with fair grants. Overall acknowledgements per second fell from 69.51 to 35.13. The slow group faced more refusals. A turn is an opportunity, not a fixed amount of compute time. The single scheduler row and scans also consume capacity.
!cmd compare
?Why can SKIP LOCKED allow three leases under a two-lease cap?|Two workers can observe one existing lease and lock different delivery rows. Serializing the grant decision lets the second count the first worker’s committed allocation.|If the cap is two, can three physical requests ever overlap?
>operator|Operator controls|sliders-horizontal|Stop a destination safely
Swiggy has a bad URL and its old key may be compromised. Choose controls according to what is already in flight.
## Decide what should stop
|Operation|Effect on the ₹500 event
|Unsubscribe|Future subscription snapshots change. Existing D1 keeps its target.
|Edit|New acceptances resolve the new URL. D1 retains the old version.
|Disable|Prevents new send authorization. Already authorized HTTP may finish.
|Cancel|Ends pending or blocked D1 with an operator reason. A leased run conflicts.
|Review|After correcting a denied destination, explicitly release it for re-evaluation.
The local operator uses a database credential, separate from a publisher token. Policy mutations and their audit entry commit together under the admission lock. Audit records include effective OS user, action, target, related ID, timestamp and reason. Shared accounts weaken attribution. Keep tickets free of secrets. A privileged database owner remains trusted.
@cmd/relay/operator.go|case "cancel"|20|Find the conditional cancellation
## Rotate with an overlap
Issue a new publisher token, switch the publisher and then revoke the old token ID. For a planned signer change distribute a fresh UUID-named file to workers and operator. Configure the receiver to trust both keys first. Rotate the endpoint and verify the next attempt key and receipt. Allow the freshness window plus in-flight margin before retiring old trust.
For emergency revocation, detach the signing ID across the project, remove receiver trust and remove mounted material. Restoring the file alone cannot revive a revoked identity. A worker checks the current reference just before sending. An old signature already on the network cannot be recalled.
@docs/stages/V4.md|### Credential procedure|6|Read the operator sequence
## Inspect before changing anything
Use the local read-only checks below after provisioning the development fixture. For the isolated service, use scripts/private operator inside its namespace. A nonzero missing_attempts count means stop and inspect history integrity. A group above limits may indicate configuration drift. Let current leases resolve under the agreed profile.
!cmd audit
?An endpoint was edited ten minutes ago. Why does yesterday’s job still hit the old URL?|The delivery pinned its immutable version at acceptance. A current disable can prevent new authorization. To move eligible failed work, use an explicit recovery run with an owned version.|Which configuration may still change for a pinned run?
>redrive|Redrive & retention|history|Repair one broken run
Accounting failed. Fulfilment already released the order. Recover accounting while preserving both histories.
## Make recovery an explicit decision
Inspect the source’s terminal state, late observations, current endpoint policy, payload and prior effects. A terminal state alone says little about external action. The delivery detail’s redrive_eligible flag is a pre-quota estimate. The operator rechecks under lock. A recovery requires a reason, key, explicit version of the same endpoint and no active sibling for this event and endpoint.
A matching recovery key returns the existing run ID. Change the source, version or reason and the fingerprint conflicts. The database limits active siblings across versions. Eight recovery runs per target bound history. A recovery inherits the event ID and bytes and gets its own attempt budget, ending no later than original payload expiry.
@cmd/relay/redrive.go|func redrive|31|Inspect replay before eligibility and quota
## Four clocks, four different jobs
!retention
The event’s age governs payload availability. A run’s terminal time starts its attempt-detail clock. Event-linked operator actions extend identity retention. The receiver’s 35-day deduplication floor is independent of the five-minute signature freshness check. The lab retains synthetic receiver rows for the lifetime of the fixture.
## Delete in bounded passes
A preview selects up to 32 expired pending or blocked runs, 32 payloads without active work, 100 attempts with cascading observations and four eligible event families. The selections happen before mutations. If this pass expires a run, its payload may only qualify on the next pass. The operator schedules repeated passes per project. Preview is an estimate in a moving system.
Identity cleanup requires no payload, active work or remaining detail, plus at least 30 days since acceptance and linked actions. It removes the linked runs and audit together. General configuration audit survives. A replay after final removal may become a fresh event.
@cmd/relay/cleanup.go|func cleanup|25|Read the four batch selectors
?A six-day-old event is redriven with a fresh 24-hour budget. Can the operator give it another week?|No. The deadline is the earlier of the new run’s lifetime and original payload expiry. A later operator action can extend metadata retention without extending payload use.|Why can a second cleanup pass find more work?
>routing|Subscriptions & fan-out|git-fork|One payment, several teams
Fulfilment needs to release dinner. Accounting needs to record revenue. Both care about payment.captured and either can fail independently.
## Choose a selector
The original route includes a logical endpoint and returns event_id and delivery_id. The recipient route ^POST /v1/recipients/{recipient}/events^ selects exact event-type subscriptions within that single merchant. It uses the literal subscriptions in the fingerprint. A new subscription has a unique membership key, so registering the same mapping again cannot create another target.
!fanout
## Freeze the decision
Under the shared admission lock one SELECT reads type membership, enabled flags and current versions. A supported operator edit comes before or after the decision. Excluded disabled endpoint IDs remain in the receipt. Zero targets is a durable no_targets response. Adding a new subscription tomorrow will not backfill E1. The 21st enabled match rejects the whole event and leaves the key free. Up to 32 endpoints can be provisioned per recipient.
@cmd/relay/routing.go|func resolveTargets|28|Compare an explicit endpoint with a subscription snapshot
A single data-modifying SQL statement stores the shared event and payload, then expands its target set into independent delivery rows. A background expansion service would have to reserve capacity up front and recover partial target creation. Bounded synchronous work lets 202 cover every target at once.
## A failed sibling survives repair
!flow fanout
After recovery, the original receipt still lists two targets. The event’s current counts include **three runs**. Two are acknowledged and one is exhausted. The independent receiver databases each contain one effect. Inspect this yourself at the two breakpoints below.
!cmd pdb
?A subscription has zero matches. Does the producer retry until someone subscribes?|A 202 no_targets is the committed routing decision. It consumes retained event and payload capacity but zero outstanding units. Matching retries return that same empty decision.|What if the original endpoint is disabled instead of unsubscribed?
# Release & recovery
>deploy|Private deployment|lock-keyhole|Inside the private deployment
A working demo can use a shared development owner. Operating a service means deciding who may connect, mutate state and recover authority.
## One host, deliberately restricted
The V6 rehearsal creates a Linux user and network namespace with only loopback enabled. The service runs native binaries and an isolated PostgreSQL cluster. Private API ingress uses TLS 1.3 with a local certificate. Both certificate and key must be readable and match. The API’s probes and metrics share TLS. Worker diagnostics remain loopback HTTP. Tested merchant traffic uses explicitly allowed local HTTP fixtures.
@scripts/isolated|1|10|See exactly what network the exercise creates
The service trusts the operating user. Database roles separate migration ownership, operator authority, API inserts and worker transitions. A publisher bearer token grants a narrower project-scoped HTTP surface. No public signup or arbitrary URL registration exists. The example cannot demonstrate public Internet egress or regional failover.
@deploy/grants.sql|1|22|Compare API and worker database privileges
## Secrets in the development setup
scripts/dev-init uses a restrictive umask and 32 random bytes encoded as hex to create .dev/postgres-password once. Compose exposes the host file to PostgreSQL at /run/secrets/db_password via POSTGRES_PASSWORD_FILE. The host file is plaintext protected by permissions. Editing it does not change an already initialized database role. Go reads its configured file. Private operation uses different credentials per role.
Signing keys are separate again. Only distribute material to the parties that sign or verify. Never put a token in a log, trace label or audit reason. See the threat model for the boundary between trusted operators and untrusted HTTP input.
@docs/threat-model.adoc|1|16|Read the actual deployment assumptions
## Bring it up and take it down
The private runbook provisions a fresh RELAY_HOME from within the isolated shell. Use start for an existing one. Keep all service processes inside that namespace, check TLS readiness with the provided CA and allow 12 seconds for shutdown in the documented sequence. A shell outside the namespace cannot reach its loopback service.
@docs/runbooks/private.adoc|make build|34|Open the exact start, fixture and stop procedure
?Why does a healthy host browser fail to reach an isolated loopback API?|The listener is inside another network namespace. Run the documented TLS probe from that same shell with its trusted certificate. A private namespace deliberately has no host-published port.|Which secrets does an API publisher actually need?
>upgrade|Schema upgrades|layers|Cross the schema boundary
A V5 worker refuses schema 6. A final V7 worker requires it. How do you upgrade while preserving a running queue?
## Why this column exists
A worker reschedules D1 and overwrites due. Hours later an analyst asks how long the previous attempt waited after it became eligible. Subtracting the latest due time from an earlier allocation gives invented evidence. Schema 6 records eligible_at on each immutable attempt during its claim. Old writers leave it NULL, an honest gap.
@migrations/00006_eligibility.sql|1|9|Read the additive migration
## Build a compatibility bridge
!flow upgrade
The old V5 binary only accepts schema 5. Build the reviewed intermediate release at 96e5673 using scripts/build-bridge. It understands 5 and 6. Deploy the bridge first, migrate once with the newer binary, refresh grants and verify the bridge still handles retained work. Replace it with the final roles requiring 6. Application rollback can return to the bridge while keeping schema 6.
An open-ended check such as version ≥ 5 would silently accept incompatible future changes. Readiness checks compatibility and critical privileges. Request, claim and operator paths check compatibility too. A misconfigured load balancer cannot stop an autonomous worker by itself.
@cmd/relay/main.go|func compatible|23|Inspect the exact release gates
## Limit the blast radius
Migration locking has a 1.5-second lock timeout, five-second statement limit and one-minute operation deadline. Inspect blockers and reschedule if needed. Quiesce incompatible changes. Crossing the earlier payload migration needs room for a copy. A destructive rollback cannot reconstruct previously deleted history.
The rehearsal introduced a synthetic schema 999. Both roles lost readiness and the API refused an event. Restoring the supported version let the processes recover. Use this failure scenario in the disposable recovery harness.
!cmd recovery
?Why does the bridge accept exactly two schemas?|One is the installed schema and the other is a reviewed additive change. Keeping old writes valid allows staged rollout and application rollback. Arbitrary future migrations have no such guarantee.|Why leave earlier eligibility timestamps empty?
>restore|Backup & restore|hard-drive|What survives a restore?
A merchant cannot un-ship dinner because Relay restored an older database. Recovery has to account for the world that kept moving.
## Two timelines after the dump
!flow restore
A pre-backup event can retain its original ID yet lose a later acknowledgement. An event accepted after backup can disappear entirely. Its original key may now create a fresh ID. Both can cause another arrival. Only an independent business identity at the receiver covers the second case.
## Restore data with authority closed
**Fence the old writer.** Stop publication and service roles. Verify the primary cannot resume, including its access to the network. Start a fresh, empty replacement home with runtime logins closed. A split brain would let two schedulers independently send the same obligations.
**Verify and quarantine.** The private procedure uses a verified encrypted logical dump and separate passphrase. A partial restore marker blocks startup. A dump can predate a revocation. Quarantine revokes all historical publisher and signing references and disables endpoints before reopening traffic.
@deploy/quarantine.sql|1|16|Read the atomic quarantine operations
**Reconcile before reopening.** Compare surviving producer receipts and merchant effects against restored identities, payloads, leases and attempts. Review destinations. Provide fresh receiver trust, rotate keys, explicitly enable reviewed targets, issue new credentials and verify the new TLS trust. Let expired reservations be reclaimed. Confirm drain and take a new backup.
## What was actually measured
In the recorded drill the dump was 4.32 seconds old at fencing. Service became usable after 1.30 seconds from replacement initialization. Drain took 25.68 seconds, including the old lease. Seven receipts spanned five message identities and four distinct payment effects. Those are separate recovery questions.
@benchmarks/v6-recovery.json|1|35|Inspect the recorded recovery evidence
The demo targets at most an hour of loss and five minutes to usable service, with scheduled half-hour backups proposed. It exercised separate directories on one disk. The surviving producer and receiver stores were assumptions. Independent media, an unattended schedule, point-in-time recovery and high availability need separate verification.
?The backup is recent. Why revoke every restored credential?|A post-backup revocation may be lost. Without a trusted external inventory the safest tested recovery starts closed, reissues authority and reviews destinations before dispatch.|What protects a capture that receives a new event ID?
>performance|Performance study|chart-no-axes-combined|A fast API can hide a queue
At 80 arrivals per second, every POST succeeded in both single-worker trials. At cutoff 75 and 73 deliveries were still unfinished. Which number would you put in a capacity report?
!bench
## Freeze the question before measuring
The V7 study schedules open arrivals against a monotonic clock. A closed loop that waits for each response silently reduces demand when Relay slows. The generator records drops when 32 clients are busy or an arrival is over 100 ms late. A durable source manifest is written before sending. Each case uses a fresh cluster and two repetitions with no discarded warmup.
The fixed grid requires both 18-second trials to have no drops, refusals, ambiguity or terminal failures, at least 99% acknowledged by cutoff, at most five extra outstanding since midpoint, and complete final accounting. One worker with four slots passed at 30/s. At 80/s its POST p95 was about 4 ms but first-allocation p95 approached a second. The true transition between tested rates is unknown.
@benchmarks/protocol.adoc|== Questions|19|Read the hypotheses and decision rules
## Always ask about the denominator
The 38 records contain 25,740 attempted arrivals, 22,908 accepted events and 2,832 refusals. Fan-out created 23,598 obligations. All matched distinct effects after drain. A completed-only p95 can hide unfinished work. A p95 is the threshold at or below which roughly 95% of the measured cohort fell. Keep runs separate. Averaging percentiles cannot reconstruct the combined distribution.
## What changed with a second process?
Two workers with two slots each left one unfinished at 80/s in each run. The four total slots were held constant but two pools have room for eight database sessions. Claim means, lock waits and CPU scheduling changed together. This experiment cannot isolate process count as the cause. The real users here were synthetic clients on the same WSL2 machine.
!cmd study
?Can you promise 80 deliveries per second in production?|Only the two-process synthetic case passed that short criterion at 80/s. Report duration, slot count, connection headroom, refusals, unfinished work and final reconciliation. No sustained production limit was established.|What extra experiment would isolate connection pool headroom?
>tradeoffs|Design review|git-pull-request|Defend the architecture
A design review starts with a failure the system must survive. Use evidence from the release to decide what you would change next.
## Find expensive work before proposing infrastructure
The profiling fixture combines 6,000 historical rows and 240 signed deliveries. A rolled-back execution of the real locking query found 240 payload lookups for a single grant. The scheduler also serializes decisions. That is a reason to investigate ranking and fetching order. It does not prove a new index or cache helps.
@benchmarks/v7-profile.txt|1|21|Inspect the query plan and profiling method
A useful experiment would select the winning ID before fetching its bytes while preserving policy checks and row locking. Compare the same workload, both repetitions and independent accounting. Measure claim time and healthy delay alongside throughput. A faster query that starves a tenant changes the product.
## When would another component pay for itself?
|Proposal|Benefit to test|New obligation
|Kafka ingress|An existing event stream feeds Relay|Coordinate source offsets, replay horizons, poison records and stable identities after database commit.
|Redis wakeup hints|Reduce discovery latency for idle queues|Preserve polling fallback for lost hints and PostgreSQL authority over claims.
|Batch grants|Spread scheduler overhead across several slots|Bound prefetched work, avoid idle leases and remeasure fairness.
|Managed webhooks|Delegate operational burden|Evaluate destination controls, audit, migration, retention and effect guarantees.
The shipped core stops at V7. Kafka and Redis are optional roadmap experiments. Neither directly removes the cost of ranking candidates while holding a row lock. Public hosting, strict ordering, unlimited replay and multi-region failover remain outside the demonstrated scope.
@docs/adr/operation.adoc|== 016|5|Read the release decision
## Your final whiteboard exercise
Start with a blank page. Draw the producer, Relay and merchant databases. Mark their commits. Drop an HTTP reply at each boundary. Now add an accounting subscriber, freeze the worker, rotate a key and roll back Relay’s database by one minute. Explain which IDs survive each change, which query you would inspect and which team can prove the payment effect.
If you can answer without hand-waving, open Interview prep. Give each explanation out loud before revealing the answer. Return to the matching source whenever the evidence feels vague.
!cmd checks
?A reviewer wants Redis because the queue is slow. What would you measure first?|Separate idle discovery time, time eligible but unallocated, time in the connection pool, scheduler lock waits, query execution and network time. A wakeup hint may help idle discovery. It cannot shorten an expensive ranking query by itself.|What correctness test must a faster scheduler still pass?
`;
