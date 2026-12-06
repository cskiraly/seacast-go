# Changelog

This file says what each release of seacast-go changed. The bindings are modules of their own, tagged
`bindings/<name>/vX.Y.Z`; each section names the bindings' tags made with that release. The dates are the tags'.

## v0.7.1 (2026-12-06)

v0.7.1 changes no library code and no API; it removes three unused test helpers (`hexBytes`, `le32` and `header`).
It rewrites the README, moves the release history into this file, and corrects and adds documentation: the package
overview, comments that still described the go-libp2p-pubsub fork the core came from, comments on exported names that
had none, and what a node keeps of a chunk it is given. CI now tests each module on its own, with staticcheck and the
race detector; tests the bindings against the core in the same checkout, with the race detector; and builds a program
that imports the six public packages from the checkout as an importer would, with the README's `replace` line. It
runs on every pull request, not only those to `main`, and on tags too.

Bindings: `bindings/gossipsub/v0.3.1` and `bindings/waggle/v0.4.1` (comments only; each still requires v0.7.0).

## v0.7.0 (2026-12-06)

v0.7.0 changes three things a node does by default. With the node's own relations (the stream and Waggle bindings),
a source offers its chunks to its relation, seacast.md §4.7's `source_pool`, and to every link only when that
relation is empty; before, it offered each chunk to every link. `Config.SourcePoolLinks` keeps the old pool for
comparisons. `NewNode` panics on a config with relations and `RelationParams.M` above 1, which its pools, reading
colour 0 only, would have run wrongly. And `Config.OfferGroupsPerPeer` bounds only a peer's groups whose gate is
still shut, as §4.3's admitted does: an offer of a group whose gate is open is always kept.

v0.7.0 also adds, each off unless set: a type's custody (`Custody`, `Config.CustodyCounts` and
`Config.ZeroCustody`), so that a peer's interest in a family's group is derived from its node id (seacast.md §1.1,
§1.2); a striping source (`Config.Stripe`, §4.7's `candidates_for_source`); a paced source that offers at publish
(`Config.SourceOffersPublish`); a cap on a group's new asks (`Config.AskCap`); one open ask of a group per peer
(`Config.OneAskPerPeer`); and the cancel of every chunk queued to a peer that claims the whole group
(`Config.CancelClaimed`). For measurements: `Config.Trace`, `Node.Relation`, `FamiliesWithDuty`, `JoinOf`, the
driver's `OnWritten`, the writer's `Popped`, and five counters (`AskCapHeld`, `AskCapRefill`, `OneAskHeld`,
`OneAskFreed`, `OfferUnadmitted`). The gossipsub binding gains `Config.Stripe`, and the Waggle binding `Config.Read`
and `Config.Written`.

Bindings: `bindings/gossipsub/v0.3.0`, `bindings/waggle/v0.4.0`.

## v0.6.0 (2026-12-02)

v0.6.0 lets a node decode on the bindings. Before it, no binding gave the node a decode worker, so no node decoded at
the node: none served or pushed a chunk it could have rebuilt. With `driver.Config.Decode` (the stream and Waggle
bindings) or the gossipsub binding's `Config.Decode`, the binding runs each decode's work off the node's goroutine:
the node decodes the groups of each type that decodes, serves the chunks it rebuilt and, with `PushRebuilt`, pushes
them to its peers short of the threshold (seacast.md §4.6). Three counters are new: `CellRebuilt`, `DecodeFailed` and
`Cancelled`. The gossipsub binding's `Config.Written` reports the chunks each write carried.

v0.6.0 also changes `Decoder`, a type's decode. It is given the chunks the node holds, not their indices, and its
work returns a `DecodeResult`, which carries the object the group makes (§4.6's `payload_of`) beside the chunks. The
node hands that object to its host in `EventDecoded`, so the application needn't decode the group again. A type
written for v0.5.0 changes its `Decode` to the new signature. `DecodeJob` changes with it: `Held` is the chunks, and
`Work` returns the result, which the worker hands to `Decoded` as it is. The gossipsub binding drops a decode's result
that comes back after a mux removed its driver.

Bindings: `bindings/gossipsub/v0.2.0`, `bindings/waggle/v0.3.0`.

## v0.5.0 (2026-12-01)

v0.5.0 adds the gossipsub binding, and what its node needs from the core, all as additions. A node keeps a standing
request, a WANT marked standing or one from a peer that declared the type, and answers it when the chunk is stored,
on every binding. `Config.KeepAsked` and `Node.Asked` let a binding take a chunk only as the answer to its own ask,
and `Config.WantGroupsPerPeer` bounds the groups not yet open that one peer's WANTs may name. A host may say whether a
linked peer that sent no JOIN counts as joined (`LinkJoins`), and which ids a peer said it doesn't want
(`UnwantedIDs`).

Bindings: `bindings/gossipsub/v0.1.0`.

## v0.4.0 (2026-12-01)

v0.4.0 changes `driver.Driver`'s `Do` and `Publish`, which take the caller's context first: a call whose context
ends before the node's goroutine takes it never runs, and returns the context's error. The node's own heartbeat now
ages and sweeps its state as a host's heartbeat does at its phases, so `HoldTTL`, `PushTTL`, `HaveTTL` and
`OfferTTL` act without `HostHeartbeat`, and a node keeps no record of a group its live window has passed, except one
it knows only from a peer's holding or filled only through another group's chunks. A type's `Verify` can answer
`VerdictIgnore`, which drops a chunk without a fault for its sender and takes it as the sender's answer; a later copy
is checked again. A binding's sender can say which chunks of a batch it left unwritten (`driver.SkippingSender`), and
their room goes back at once.

Bindings: `bindings/stream/v0.2.0`, `bindings/waggle/v0.2.0`.

## v0.3.0 (2026-11-29)

v0.3.0 moves the byte encoding from `seacast` to `wire`, with no forwards left in `seacast`: `Encode`, `Decode`,
`ReadFrame`, `ChunkID`, the message kinds, the encoding's errors and the chunks' sizes are now `wire`'s alone, so
their callers import `wire`. The messages and their types keep their names in `seacast`, as aliases of `wire`'s.

Bindings: `bindings/stream/v0.1.0`, `bindings/waggle/v0.1.0`.

## v0.2.0 (2026-11-29)

v0.2.0 adds a node that runs the protocol's rules itself.

v0.2.0 makes 28 of v0.1.0's rule functions internal, since the node now runs them. Eighteen names that SEACAST's own
bindings still use stay exported, marked experimental in the package doc. Every other name v0.1.0 exports is still
there with the same signature, and its interfaces have the same methods. What the node needed came as new names and
new struct fields.

## v0.1.0 (2026-11-27)

v0.1.0 released the protocol's rules as functions that a binding calls with its own state.
