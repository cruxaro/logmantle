# Using the Go stream client

Import `github.com/orivstelq/logmantle/client` from an application that
needs durable binary events or consumer checkpoints. The package is part
of the Logmantle Go module. Pin the module revision that contains the
client. The original v0.1.0 source predates this package. Its
`logmantle.stream.v1.Stream` service implements the four RPCs used here.

## Open a connection

Supply the numeric stream endpoint and expected voter from your static
cluster configuration. Use your principal's certificate, owner-only private
key and the dedicated stream CA. The client validates its local material
when constructed and authenticates the voter over TLS 1.3 on the first RPC.
A successful `New` does not establish connectivity or leadership. Reuse
the client across calls and close it on shutdown.

```go
stream, err := client.New(client.Config{
    Address: "127.0.0.1:17851", ClusterID: "logmantle-demo", VoterID: 1,
    CAFile: ".logmantle-demo/client/stream-ca.pem",
    CertFile: ".logmantle-demo/client/stream.pem",
    KeyFile: ".logmantle-demo/client/stream-key.pem",
})
if err != nil {
    return err
}
defer stream.Close()

ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
defer cancel()
receipt, err := stream.Append(ctx, "camera", 1, payload)
if err != nil {
    return err
}
// Persist the receipt and next producer sequence in the application's state.
_ = receipt
```

Every RPC requires a context deadline. The earlier of that deadline and
five seconds applies. The client returns a local validation error for a
missing deadline or invalid bounds. A call cancelled before submission
returns `NotSent` if it had a deadline. Stopping the wait during a
mutation can leave the result unknown.

## Handle a lost response or a follower

Use `errors.As` to inspect a failed operation. The error keeps its
underlying transport cause. Deadline and cancellation errors can also be
checked with `errors.Is`.

```go
var failure *client.Error
if errors.As(err, &failure) {
    switch failure.Kind {
    case client.NotLeader:
        // LeaderID is 1, 2, 3, or zero when unknown. Look up the voter
        // in trusted configuration and authenticate that identity.
    case client.UnknownMutation:
        // Keep this producer's current sequence and original payload.
        // Resolve this write before submitting its next sequence.
    case client.SequenceRejected, client.RetryConflict:
        // Stop and inspect the producer's durable local state.
    }
}
```

A leader hint is advisory. It carries no endpoint or authorization. The
client does not redirect or replay an operation. gRPC may retry transport
work when it has evidence that the request was never processed. A lost
append receipt can follow commitment. Repeat the same principal, producer,
sequence and bytes to obtain the original offset while that sequence
remains the latest. Serialize production for each producer ID. The client
does not allocate sequences, store payloads or recover a producer's state.
Duplicate and rejected commands can consume log capacity.

For a failed checkpoint write with `UnknownMutation`, read the checkpoint
on the current leader before continuing. Use the same group and offset
when a repeat is appropriate. Share a consumer group only when your
application coordinates which contiguous prefix has actually finished.

## Read and checkpoint

Call `ReadCheckpoint(ctx, group)` for the last processed offset. An absent
checkpoint returns zero. Start at that offset plus one. `Fetch(ctx, offset,
client.FetchOptions{})` returns up to 64 events with the default 256 KiB
encoded page limit. A nonzero `MaxRecords` can raise the count to 128.
A nonzero `MaxBytes` must be between 32 and 262,144. A page too small to
fit the first event yields `ResourceExhausted`.

Events carry contiguous one-based offsets and binary payloads. `HighWater`
is the last applied event in this quorum-confirmed read. Use `NextOffset`
to continue. An empty page at the tail leaves the cursor unchanged.
Delaying the next poll and bounding its deadline prevents a busy loop.
A request beyond the tail plus one returns `OffsetOutOfRange`.

Process each event before calling `CommitCheckpoint(ctx, group, offset)`.
If a process stops after emitting an external result and before recording
its checkpoint, it may emit that result again. Use an idempotent sink keyed
by the event offset within the cluster when repeats matter.

## Try the digest consumer

The [example program](../examples/go-client/main.go) reads one binary
payload from stdin, appends it, then prints the offset and SHA-256 of
each event between the checkpoint and the new receipt. It advances the
checkpoint only after the output write succeeds.

For an existing [demonstration cluster](COMPOSE.md), find the voter and
endpoint using `go run ./tools/demo leader`. The following command assumes
that voter 1 is the leader. Replace both flags if the reported voter
differs. Any self-hosted cluster with matching stream credentials can
run the same example.

```sh
printf '%s' 'frame-0001' | go run ./examples/go-client \
  -cluster logmantle-demo -node 1 -target 127.0.0.1:17851 \
  -ca .logmantle-demo/client/stream-ca.pem \
  -cert .logmantle-demo/client/stream.pem \
  -key .logmantle-demo/client/stream-key.pem \
  -producer camera -sequence 1 -group frame-audit
```

Repeat with the identical payload and sequence. A completed checkpoint
leaves no output. For a second event, change the payload and use sequence
2. If the initial request reached a follower, use its leader hint or run
leader discovery again. Preserve the sequence when resubmitting.

To run the example's integration checks without Docker or persistent
credentials, use `go test -race ./client ./examples/go-client`. The fixtures
run three fixed voters with separate peer and stream authorities, real
loopback TLS connections, and disposable local storage.
