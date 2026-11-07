# Topics: the embedder gate

Part of the [Topics design](topics.md), which indexes every section.

## The embedder gate

### One gate per serve

recall serve has exactly one gate. serve.OpenRuntime creates it, with
its log sink, before any worker starts, whether or not an embedder
resolved, and Runtime.EmbedGate returns it. Every producer of the
process shares that one gate.

### Who passes the gate

Message batches (SideMessage, KindMessage) come from three producers:

  - the item embed worker (ProducerItemEmbed);
  - the chunk worker (ProducerChunk), for its chunk-text embeds and
    for its embed-health re-send, the re-send of the latest answered
    chunk text that the embedder's health breaker uses as its probe;
  - the upgrade engine (ProducerUpgradeReembed), for its re-embed loop
    and its coverage check, which receive the gate through
    upgrade.EngineDeps.EmbedGate (the check through
    upgrade.CoverageConfig.EmbedGate, which Run fills from it).

Topic-side batches (SideTopic) are Topic work batches (KindTopicWork)
and backlog batches (KindBacklog), admitted with AdmitTopicWork and
AdmitBacklog. The Topic embed worker produces both kinds, keeping failed-value
retries and split calls at their selected rank. Its
[backlog withdrawal](topics-embedding.md#the-topic-re-embed-phase) preserves Topic work priority
while a backlog batch waits.

Query embeds (message and Topic searches, in serve and on the CLI)
and availability probes never pass the gate and are never counted as
batches. Query embeds use Runtime.Embedder; TEI availability checks use
[metadata without inference](topics-search.md#query-embedding-and-refusals).
The tier-2 Resolver and the summary worker do not pass it either.

The gate is optional on every producer: a producer built without one
(a nil *Gate) is ungated and behaves exactly as with no gate at all.
Every nil-receiver method is a no-op, admission returns at once, and
nothing is recorded or logged. Serve always supplies its gate.

### Stretches

A message producer reports each of its embedding stretches with
StartStretch and Stretch.End. A stretch runs from the moment the
producer holds work it will embed next until that work's embed call
has returned and its result has been written or abandoned, whatever
the outcome. The producers open one:

  - the item embed worker, once actual nonempty item text is resolved,
    immediately before admission, until the row's queue outcome is recorded;
    deleted items, empty text and malformed payloads open no stretch;
  - the chunk worker, once a chunk span's text is built, until the
    chunk write commits, is refused or the span is abandoned; the
    embed-health re-send runs in a stretch of its own;
  - the upgrade re-embed loop, once a non-empty batch is enumerated,
    until the batch's write and progress publish, or its halt, error
    or cancellation;
  - the upgrade coverage check, once a batch of entries with no vector
    under the new model is full (or the walk ends with a partial one),
    until the batch's write, or its halt, error or cancellation.

A claimed row alone is not work to embed. Overlapping no-op attempts must
not keep stretches open: they would hold Topic work without a message batch
advancing the turn. Producers close stretches with a deferred End, which is idempotent,
so a stretch ends on every path. No stretch spans a retry backoff, an
idle poll or an upgrade hold: between its stretches a producer's
message work is not waiting, even when its queue is not empty.
Several stretches may be open at once. Inside a stretch, each embed
call is admitted as one batch immediately before the call and
completed with Batch.Done as soon as the call returns.

### Waiting, in flight and the message turn

All four are evaluated under the gate's own mutex:

  - message work is waiting while any stretch is open or a message
    batch waits at the gate;
  - Topic work is waiting while a Topic work batch waits at the gate;
    a backlog batch is considered only while no Topic work waits;
  - a batch is in flight from its admission until Batch.Done;
  - the message turn is the set of message batches admitted since the
    last Topic-side batch completed; the first turn starts at New.

A batch waits at the gate from its admit call until it is admitted or
its context ends. Waiting reports the count per kind, so tests poll
for "held at the gate" instead of sleeping.

### Admission rules

The gate re-evaluates the rules on every stretch start and end, every
arrival, every completion and every waiter leaving:

 1. At most one Topic-side batch is in flight, and only while no
    message batch is.
 2. When a Topic-side batch completes, a new message turn starts and
    every message batch then waiting is admitted at once.
 3. Any other message batch is admitted at once, unless a Topic-side
    batch is in flight, or a Topic work batch is waiting and the
    current turn already holds a batch.
 4. A Topic work batch is admitted when nothing is in flight and
    either no message work is waiting or the current turn holds a
    batch.
 5. A backlog batch is admitted only when nothing is in flight, no
    message work is waiting and no Topic work is waiting. The Topic embed
    worker withdraws its waiting backlog when ordinary Topic work appears.

Waiting batches of one kind are admitted in arrival order. The rules
guarantee:

  - while message work is waiting, the admitted sequence never has
    two Topic-side batches in a row: after a Topic-side batch
    completes, the next admission is a message batch (rules 2, 4
    and 5);
  - a message batch waits behind at most one Topic-side batch: the
    one in flight when it reaches the gate, or the one Topic work
    batch admitted once its turn's in-flight batches drain; it is
    admitted when that batch completes (rule 2);
  - while message work is waiting it gets at least every other batch,
    and a turn may hold several message batches, so concurrent
    message producers keep their concurrency;
  - a backlog batch starts only when no message work and no Topic
    work is waiting; while it runs it is the one Topic-side batch a
    message batch reaching the gate waits behind, and when it
    completes the next batch is a message batch whenever message work
    is then waiting;
  - when only one side has work, its batches run back to back.

### The two kinds of wait

A message batch's wait behind Topic work is the time it waits at the
gate while a Topic-side batch is in flight. It is the wait the gate
bounds: rule 2 ends it when that one Topic-side batch completes. The
record and the log carry the times it is computed from, and testkit's
gate checks compute it per message batch.

The rest of a message batch's gate wait, while in-flight message
batches drain before a waiting Topic work batch, is message-on-message
wait and is not counted. TEI serves concurrent
requests from one first-in, first-out queue, so a message batch sent
beside in-flight message batches waits behind them inside the
embedder anyway, exactly as it does with no gate.

### Transparency with no Topic-side work

With no Topic-side batch waiting or in flight, rule 3 admits every
message batch at its arrival, with no limit on concurrent message
batches, and stretches change nothing for message admission: they
only hold back Topic-side batches. Message embedding then runs with
no added wait and with its producers' concurrency unchanged.

### No database lock

The gate sees input counts only, never embed input text. It imports
no store, worker, upgrade or serve package and holds no database lock
or transaction; its only lock is its own mutex, never held across an
embed call or a wait.

### Cancellation

Each admit call takes a context. When the context ends while the
batch waits, the batch leaves the gate without being admitted or
recorded, the rules are re-evaluated so it holds up neither side, and
the call returns an error wrapping the context's (errors.Is works).
A batch admitted before the cancellation is seen is returned as
admitted, and its caller completes it as usual. A batch admissible
at its arrival is admitted even if its context has already ended.
Every admitted batch must be completed with Batch.Done, idempotent,
immediately when its embed call ends and before any probe or store write,
including on cancellation and panic: a batch never completed stays in
flight and holds every Topic-side batch.

### The record

The gate keeps a bounded in-memory record for in-process tests: the
admitted batches (BatchRecord: sequence number, side, kind, input
count, and the times the batch reached the gate, was admitted and
completed) and the stretch starts and ends (StretchEvent: producer,
stretch identity, edge and time). Each list holds at most
Options.RecordLimit entries, DefaultRecordLimit when it is not
positive, and drops its oldest entries first. Snapshot returns a copy.
Times are wall-clock UTC with no monotonic reading. The wait behind
Topic work is not stored; it is computed from these times.

The opt-in `RECALL_EMBED_GATE_LOG` test seam records these same events without
input text. It is off when unset; the strict JSON line format, append behavior
and failure contract remain in the [`internal/embedgate` package comment](../../internal/embedgate/doc.go).
