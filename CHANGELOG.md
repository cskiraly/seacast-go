# Changelog

This file says what each release of seacast-go changed. The bindings are modules of their own, tagged
`bindings/<name>/vX.Y.Z`; each section names the bindings' tags made with that release, and a binding released
alone has a section of its own. The dates are the tags'.

## bindings/waggle v0.8.0 (2026-12-23)

bindings/waggle v0.8.0 adds one option, off by default; a node that doesn't set it runs as before. It requires v0.9.0
and sukunrt/go-waggle at 7c26a9dc20d1, as v0.7.0 did. The core and the other bindings have no release with it.

`Config.Adopt` is given each chunk read from a peer that decodes, before `Read`, the gate or the driver sees it, and
returns the chunk the node keeps: the same chunk, with its byte fields in arrays of the caller's choice. A simulation
that runs many nodes in one process can keep one copy of each chunk with it, instead of one per node. The binding and
the node never write into those fields, so any number of nodes may share an array as long as the caller doesn't write
into it either. `Adopt` runs on the topic's reader, so it must not block or call the binding.

`Config` gains a field, so unkeyed literals of it no longer compile.

## v0.9.0 (2026-12-23)

v0.9.0 adds one option to the core and one to the Waggle binding. Both are off by default, and a node that sets
neither runs as before.

`Config.SourceOwesRefused` has a source owe every push it chose and then dropped, because the peer's queue refused it
or before it was written, as an offer to the peer it was chosen for. Without it, the source owes such a push only to a
peer of the chunk's source pool. A striping source (`Config.Stripe`) also pushes to peers outside that pool. When every
push of a chunk went to such peers and was refused, no peer was told of the chunk (seacast.md §4.7's open item, a chunk
that is never acknowledged). The option adds no other offer: the offers at the acknowledgement and at publish still go
to the source pool. It is a rule that seacast.md doesn't have yet.

The Waggle binding's `Config.MaxFrameLen` bounds a message read on the type's topics, its metadata and pieces together.
Zero, or a value below `wire.MaxFrameLen`, keeps `wire.MaxFrameLen`, the bound before. A type that carries a whole
message in one chunk may need more, on every node that reads the type. Package `wire` still bounds each kind it
decodes, so the longer messages can only be an attached type's chunks, or of unknown kinds, which are skipped.
`Decode` keeps `wire.MaxFrameLen`.

Both `Config`s gain a field, so unkeyed literals of them no longer compile.

Known limits:
- A chunk is still named to no peer when each of its pushes stays queued to a peer that doesn't read, or is lost with
  its connection.
- On a host mesh `SourceOwesRefused` changes nothing: the host's pool decides whom the source owes.

Bindings: `bindings/waggle/v0.7.0`, requiring v0.9.0. The stream and gossipsub bindings have no release with it.

## bindings/waggle v0.6.0 (2026-12-08)

bindings/waggle v0.6.0 runs a node in EIP-8529's message format, and adds package `eip8529`, EIP-8529's aggregate as
an object type of the binding. It requires v0.8.1, whose node waits for a group's gate before it asks for the
group's chunks, and sukunrt/go-waggle at 7c26a9dc20d1, as v0.5.0 did. `github.com/golang/snappy` is now a direct
requirement. The core and the other bindings have no release with it.

`Config.Wire`, a `WireFormat`, picks the format of the binding's topics. `WireSEACAST`, the default, is v0.5.0's. With
`WireEIP8529` each message is an ObjectPieces that names its aggregate by the type's objectID and carries a
ProofChunkMetadata (`Metadata`, `ParseMetadata`, `MetadataLen`, `MaxPieces`) and a chunk's pieces, either or both. A
node in that format runs one attached type alone, which implements `ObjectIDs`, without relations and with no control
topic; `New` returns `ErrWire` for any other configuration. A peer's stream of the topic stands for its JOIN and GRAFT,
and the node's JOIN, GRAFT, PRUNE, standing WANTs and probes are not written. The binding writes a chunk to a peer once,
and keeps what it told and sent each peer until the type no longer tracks the group. A type drops a message without a
fault with `ErrIgnore` (EIP-8529's IGNORE).

EIP-8529's REJECTs that depend on what a peer told and sent before (a have that lacks a chunk the peer announced, a
chunk it sent before, a request of a chunk it announced or sent) are counted by default, within a connection and
across (`EIP8529Counts`, from `(*Binding).EIP8529Counts`), and the repeated chunk is dropped, since the binding can't
tell which connection a message came on. `Config.EIP8529Rejects` makes them violations. The package doc lists where
the binding and package `eip8529` depart from EIP-8529.

Package `eip8529` is new. Its `Type` (`New`) is EIP-8529's aggregate as an object type and an `ObjectIDs`: a group is an
aggregate, named by its `AggregateID` (`ParseID`), and its 64 chunks are the proof's. The type checks each header with
the client's checks (`Checks`), holds the first valid header per slot and aggregator, holds back an aggregate's chunks
while its header is under check, verifies each chunk's branch against the header's root, and decodes the proof once the
node holds all 64 chunks (an `Aggregate`, in `EventDecoded`). `Type.Publish` publishes the aggregator's aggregate
through the binding's driver. The package also has EIP-8529's proof chunking and commitment (`Chunks`, `ChunkLen`,
`Join`, `ProofChunksRoot`, `NewTree`, `Tree`, `Branch`, `Root`, `VerifyBranch`), the SSZ forms of its messages' fields
(`Header`, `ParseHeader`, `ProofChunk`, `ParseChunk`, `Piece`, `ParsePiece`, `DecodePieces`, `EncodePieces`,
`MaxCompressedLen`, `MaxMessageLen`, `ErrMalformed`), and the slot clock of the tracking window (`Clock`,
`InclusionDelay`). Its `Config` has these hooks for the host:
- `Gate`, called when a header's check ended: the host has the node run `HeaderValidated` for the key. The chunks
  that arrive while the gate is closed wait in the node's deferred store, which the node's
  `seacast.Config.PendingPerPeer` bounds; with 0 they are lost, since a peer sends a chunk once.
- `Violation`, told of a peer whose header failed the client's check after the binding took the message.
- `Retained`, told of each chunk of an aggregate the first time `Verify` accepts it, a chunk that waited for its
  header's check included, and not of the aggregator's own chunks. An aggregate's `EventDecoded` comes after the
  `Retained` of each of its chunks.

`Type.Publish` refuses, with `ErrAlreadyTracked`, an aggregate whose header the type holds already: a peer's that
passed its checks, or its own from an earlier `Publish` whose chunks the driver took. A `Publish` whose driver call
failed may be made again. An aggregate the type tracks without its header is published, and the node then reports no
event for what it had received of it, so a host that records what it receives ends that record itself.

`Config` gains `Wire` and `EIP8529Rejects`, so unkeyed literals of it no longer compile.

Bindings: `bindings/waggle/v0.6.0`, requiring v0.8.1.

## v0.8.1 (2026-12-08)

v0.8.1 makes the node wait for a group's gate at the two points where it asked for chunks without reading it: a retry
(`retry_offer`) and the last resort (`ask_parked`). seacast.md §4.2 asks for nothing of a group before its type can
check the group's chunks (`ObjectType.Authenticable`), and for what was offered meanwhile once it can. Before, three
asks went out at a closed gate: a retry that came due while the group's header was under check, the take-up of
`OneAskPerPeer` when a deferred chunk freed its sender, and a last resort armed before the header came. Their answers
waited in the deferred store, within `Config.PendingPerPeer`, and were dropped beyond it. Now the retry and the last
resort ask nothing at a closed gate and record that they met it, so that the gate's opening asks for the group's offers.
Meeting the gate records no `known_at` of the group, as in seacast-rs's `retry_offer`, so a retry after the group's
offers lapsed doesn't start `Config.StartDelay`'s clock. `LastResorts.AskParked` reads the gate when its env has an
`Authenticable` method; the method is optional, so implementations of `LastResortEnv` keep compiling. The API is
unchanged.

`Node.GroupKnown` at a gate still closed now opens nothing and keeps its record that something met the gate, so that
the `GroupKnown` of the opening asks for what waited. Before, the first call cleared the record and the second asked
for nothing. `ObjectType.Authenticable`'s doc says that a type whose gate closes must tell the node when it opens,
names the groups that `HeaderValidated`, `BlockInstalled` and `GroupKnown` each open, and says where the node reads the
gate.

Known limits:
- The node reads the gate when it chooses an ask, not when the writer sends it. A gate that closes in between gets the
  ask, and the answer waits in the deferred store as any copy that meets a closed gate does. seacast-rs reads the gate
  at the same points.
- A claim's probe, for a group that completed and whose later decode duty runs, reads no gate. No type in this module
  has both a later decode duty and a gate that closes.
- A retry or a last resort may ask while an opening waits for the host's `FinishGate`. The gate is open then, so §4.2
  holds, but the ask may fetch a chunk whose kept copy the host is still resuming.
- `GroupKnown` reads the gate, then the groups whose offers it asks for; a gate that closes in between opens nothing,
  and the record is gone. `HeaderValidated` clears the record only of the groups whose offers it asks for, so a later
  `GroupKnown` can count an opening (the `Gate` counter) that asks for nothing. No binding in this module calls
  `GroupKnown`.

`ObjectType.Authenticable`'s doc gives the first, second and fourth.

Bindings: none; each still requires v0.8.0.

## v0.8.0 (2026-12-07)

v0.8.0 adds the options a node needs to run as EIP-8529 (WOOF) describes, gives each choice that the protocol leaves
to the node a typed option, checks a node's configuration before it runs, and makes the writer, the queue, the
relations and the driver's hand-over cheaper. It unexports the rule types and functions that no importer names, and
the driver's link calls take a context; the breaks are listed below.

Each choice of chunks or peers that the protocol leaves to the node is now a field whose type names its strategies.
The zero value of each type is what the node did before, so a configuration that doesn't set the field runs as
before: `Config.AskOrder` (`AskAsListed`, `AskRarest`), `Config.RetryPeer` (`RetryUntried`), `Config.PushOrder`
(`PushFewestHeld`), `Config.PushTieBreak` (`TieDraws`, `TieHash`) and `WriterConfig.Pick` (`PickQueued`,
`PickRarest`). `NewNode` and `NewWriter` refuse a value outside its type's set. `WriterConfig.Rarest` is deprecated:
set `Pick` to `PickRarest`, which `Rarest` still sets.

The options for EIP-8529 are set as seacast-rs's `TypeParams::woof` preset sets them, and each is off by default:
- `Config.LoneType`: on a node without relations and without a host mesh, the one type every link counts as joined
  on, so that offers of it are asked for and every link is eligible for the heartbeat's gossip. Before, such a node
  took every link as joined on the payload alone. `NewNode` refuses it with relations or on a host mesh.
- `WriterConfig.SendOnce`: the writer sends a chunk to a peer at most once, pushed or served, an answer to the peer's
  probe among them (EIP-8529's "MUST NOT send a peer a chunk it sent the peer before"; seacast-rs's `send_once`). A
  later copy is dropped at its pop (the `SentOnce` counter, the `PopSentOnce` pop fate). A chunk the binding leaves
  unwritten, or whose write fails, is not recorded. The record is per link, not per peer as EIP-8529 says, and goes
  with the group's expiry: a new link to the peer starts with none.
- `AskRarest`: the node asks first for the chunks of a group that the fewest of its peers offered (EIP-8529's request
  rule), and ties keep their order. The order holds in every list of the group's asks: an offer's candidates after
  their draw, the indices held back, the retries that waited for a free announcer, a gate's ledger, the host's
  candidates in `SelectOffers` and the IHAVE limits' held-back asks. With `OneAskPerPeer` it decides which index a
  free peer is asked for. `Offers.Count` is new: the number of peers whose offer of a chunk the node keeps.
- `TieHash`: `choose_push` breaks ties between peers that hold the same, at the source and at a relay, by the first 8
  bytes of SHA-256 of the chunk's group id, its index and the peer's node id, larger first (seacast-lite.md §5.3's
  tiebreak), so that the order of tied peers may differ from chunk to chunk. A peer whose node id the host doesn't
  know ranks 0, and `NewNode` panics on a host without node ids: the Waggle binding always has them, the gossipsub
  binding's `New` panics, and the stream binding ranks every peer 0 unless the application calls `Driver().NodeIDs`
  before `Run`.
- `Config.PushPhase` (seacast-rs's `push_phase`, EIP-8529's `PUSH_PHASE`): once `PushPhase` has run since the node
  stored its first chunk of a group, the node pushes none of the group's chunks it forwards or rebuilds, the host's
  peers beyond the budget included: it offers a forwarded chunk instead (`PushPhaseOver`), and its holding names a
  rebuilt one. The group's source is not bound.
- `Config.StartDelay` (seacast-rs's `start_delay`, EIP-8529's `REQUEST_DELAY`): the node asks for no chunk of a
  group until `StartDelay` has run since it learned of the group. Offers that come earlier wait in the offer table
  (`StartDeferred`), and so does what the retry would ask. Then one timer per group (`TimerStart`) asks what is
  offered and not held, within the ask cap, the rarest first with `AskRarest` (`StartEnded`, and `AskWhyStart` in
  the trace). A claim's probe is not delayed. seacast-rs also starts the delay when a declared peer asks for an index
  of the group or when the node declares a sample of it; seacast-go doesn't, so with declared peers its delay can
  start later.

v0.8.0 checks a configuration before a node runs it. `Config.Validate` reports the faults a configuration shows by
itself, and `WriterConfig.Validate` a writer's. `NewNodeWith` makes the node `NewNode` makes, but returns every fault
of the configuration, joined, where `NewNode` panics with the first. Its `NodeOptions[P]` carries the trace hook as a
function the compiler checks (`NodeOptions.Trace`), so `Config.Trace`, an `any` checked at run time, is deprecated.
`driver.NewWith` builds the driver's node through `NewNodeWith` and returns the writer's faults first; `driver.New`
still panics. Each binding's `Config` gains a typed `Trace`, and a `Validate` that returns the faults its `New` finds
against the binding's host.

v0.8.0 changes what a node does in five places:
- `Publish` checks its input before it registers the input's group. An empty input, one that is not one group's
  chunks in index order, and one of an expired group register, store and send nothing. `PublishResult.Outcome` says
  how a publish ended: `PublishDone`, `PublishNoPeer`, `PublishEmpty`, `PublishRefused` or `PublishExpired`.
  `Refused` stays.
- A chunk stored under a group it projects into registers that group for the live window, so that with a live window
  and no `HoldTTL` a row the node met only through a column's cell no longer outlives its slot.
- A projection into a group whose slot is ahead of the node's is skipped and counted (`FutureProjection`); the chunk
  fills its other groups as before.
- A gate's first asks are held under the ask cap (`AskCap`), as seacast-rs's `retry_offer` holds them. `AskCapHeld`
  counts each hold, so an index held back again at a gate's replay counts again, as on the offer path.
- A driver call whose context ends after its hand-over, but before the node's goroutine starts it, no longer runs,
  and returns the context's error.

v0.8.0 breaks the API in these places:
- The rule types and functions that no importer names, the group machine and `EntryKind` are unexported: the types
  `BeyondEnv`, `ChunkEnv`, `DropGroupEnv`, `GateEnv`, `GossipEnv`, `GossipHistory`, `GroupBits`, `HoldingEnv`,
  `OfferEnv`, `Origin`, `PaceEnv`, `PaceJob`, `PaceQueue`, `PeerHoldings`, `PeerState`, `Pushes`, `RetryEnv`,
  `Served`, `SourceEnv`, `SourceSend` and `WantEnv`; the functions `ChoosePush`, `ForwardCandidates`, `GuardFails`,
  `Known`, `OwedOffer`, `PaceStale`, `Pick`, `Projected`, `RankPush`, `Rarest`, `RetryOffer` and `WantsFromMe`; the
  group machine's `Machine`, `NewMachine`, `Env`, `Group` and `GroupState`, with `Collecting`, `Complete`, `Decoding`
  and `Invalid`; and `EntryKind`, with `Candidate`, `Skip` and `Stop`. Two experimental types stay exported,
  `PushChoice` and `Asks` (the package doc's "Experimental types").
- `CellStore` is removed. Nothing implemented or named it.
- `driver.Driver`'s `LinkUp`, `LinkDown` and `Receive` take a context first, as `Do` and `Publish` do. The context
  bounds only the wait for the node's goroutine. This breaks their callers, method values of them, and interfaces
  that list them.
- `PublishResult` gains `Outcome`, and each binding's `Config` gains `Trace`, so unkeyed literals of them no longer
  compile.
- `Counters` is 99, not 94: five counters come after the others, `SentOnce`, `PushPhaseOver`, `StartDeferred`,
  `StartEnded` and `FutureProjection`.
- The gossipsub binding's `Mux.Add` refuses a driver that a mux runs or a router attached, with the new
  `ErrDriverReused`; before, it took such a driver, and a router's loop could then panic. A router's `Attach` of a
  driver that a mux runs, or of one attached before, panics. `Driver.Do` no longer runs its function when its
  context ended before the router's loop took it.
- The Waggle binding's `New` returns the node's configuration faults as an error, where it panicked, and refuses one
  configuration that v0.7.1 accepted (below).

v0.8.0 makes the node cheaper to run without changing what it decides. The byte room keeps its timers in a heap, so
`Deadline` no longer scans them all. The node asks the relations whether a peer pushes, not for the lists of all who
do, and the relations keep each list of pushers and pushees until they change. The writer gathers each group's
bitmaps once in its pick and stops at an entry no peer holds; passes by the queues that hold no ask of the group at
stop-pull; counts each index's holders as the records change; keeps a group's expiry out of the ends' locks; and
learns whether a push of a chunk is still queued from an index of the queued pushes, where it scanned the queue. The
queue counts the normal lane's replays as entries come and go, so that a full `Push` reads a count. The driver hands
each call to the node's goroutine in a pooled call, with no new closure or channel.

v0.8.0 also changes the package's layout, with no change to its API. `writer.go` and `node.go` are each split along
their sections into seven files, which move whole declarations. The package's files are then renamed so that each
name starts with the part of the node it holds (`node`, `writer`, `ask`, `on`, `chunk`, `group`, `push`, `heartbeat`,
`relations`), and no name keeps an underscore; the package doc's "Files" section says what each prefix holds. The
package has a runnable example and a test that runs two nodes through the exported API alone. The exported API's doc
comments are complete, and those that misstated the code are corrected. The core's go line is 1.26.0, and CI checks
the allocation baseline without the race detector.

The Waggle binding sets `Config.LoneType` when `Config.Types` is one type other than the payload on a node without
relations, so such a node now runs; v0.7.1's binding refused it. `New` returns `ErrTypes` for a lone type it can't
run: with relations, without a `Registry`, a column or a row alone whose type projects, or a `Driver.Node.LoneType`
that `Types` doesn't run alone. It also refuses a type other than the payload, the columns and the rows that is not
attached, which v0.7.1 accepted: each of its chunks failed to encode and took the link down, with no fault reported.
An attachment set to nil counts as none.

Bindings: `bindings/stream/v0.3.0`, `bindings/waggle/v0.5.0` and `bindings/gossipsub/v0.4.0`, each requiring
v0.8.0.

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
