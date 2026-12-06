# seacast-go

The core of SEACAST in Go.

SEACAST (Segmented, Encoded, Availability-sampled broadCAST) is a protocol for getting Ethereum's objects to many
nodes fast, from an execution payload to a single vote. The source of an object cuts it into chunks, as few as one for
a small object, and commits to them in the object's id, so that a node can check each chunk on its own; it can also
compress the object and add coded chunks. A node that forwards passes a chunk on once it has checked it, without
waiting for the whole object: it pushes the chunk to some of its peers and announces it to others. A node asks its
peers for the chunks it misses. The same protocol serves broadcast, where every node needs the whole object, and
sampled diffusion, where a node needs only its columns, rows or cells.

The protocol is specified in [seacast-spec](https://github.com/cskiraly/seacast-spec), and this code follows its
`seacast.md` at v0.12.0. It also follows one rule added after that release, in commit `764031b`: a connection's
close counts as the window's timeout of each copy still in flight on it (§4.7). The package `seacast` holds the protocol's messages, its object types' parameters and the
node that runs its rules. It names no transport. A binding carries the messages on a wire and calls the core. The
gossipsub binding runs the node inside go-libp2p-pubsub's router, through hooks that no go-libp2p-pubsub release has
yet, so it builds against a fork that has them.

## Read more

- [SEACAST: fast, lean, sampled broadcast for Ethereum, with an executable spec and a formal
  model](https://ethresear.ch/t/seacast-fast-lean-sampled-broadcast-for-ethereum-with-an-executable-spec-and-a-formal-model/26167),
  the post on ethresear.ch that introduced SEACAST (2026-10-21).
- [The same text, kept current](https://notes.ethereum.org/@cskiraly/seacast), with the results added since.
- [The specification](https://github.com/cskiraly/seacast-spec), with the simulator that runs it and its formal
  models.

## Use

```
go get github.com/cskiraly/seacast-go
```

```go
import "github.com/cskiraly/seacast-go"
```

The package needs Go 1.26. Outside the standard library it imports only `github.com/golang/snappy`, and its tests
also import `github.com/multiformats/go-varint`.

The three bindings over libp2p are modules of their own:

```
go get github.com/cskiraly/seacast-go/bindings/stream
go get github.com/cskiraly/seacast-go/bindings/waggle
go get github.com/cskiraly/seacast-go/bindings/gossipsub
```

The gossipsub binding needs a go-libp2p-pubsub with the router's hooks (`RouterHooks`), which no release has yet. Its
importer adds this line to its go.mod, for the fork at upstream v0.19.0 with the hooks:

```
replace github.com/libp2p/go-libp2p-pubsub => github.com/cskiraly/go-libp2p-pubsub v0.17.1-0.20261130221020-de8231cf19c3
```

## Packages

| Package | What it holds |
|---|---|
| `seacast` | The node (`Node`), its writer (`Writer`), and the object types' parameters. It names no transport. Its `sampling.go` holds what only sampling needs in this version, and its `payload.go` what the node runs for the payload alone. |
| `wire` | The messages, their ids and their byte encoding (`seacast-bindings.md` §1), with the libp2p stream binding's frame (§2.2). `seacast` names the messages through aliases: a `seacast.Chunk` is a `wire.Chunk`. The payload's chunk and a cell's each have a file of their own. |
| `driver` | Runs a node and its writer on goroutines, for a binding whose frames carry SEACAST's messages: the node's goroutine and timers, and a writer goroutine per link. A binding gives it links and the messages it reads. |
| `bindings/stream` | The libp2p stream binding (§2): the protocol on a stream of its own, `/seacast/2.0.0`, on a libp2p host. A module of its own. |
| `bindings/waggle` | The Waggle binding (§3): SEACAST's encoding in Waggle's `ObjectPieces`, a topic per object type, on [go-waggle](https://github.com/sukunrt/go-waggle). A module of its own, experimental: it runs the payload, or several types on a node with relations, and go-waggle's API limits its recovery from a failed write (see its package documentation). |
| `bindings/gossipsub` | The gossipsub binding (§4): a `Driver` runs the node inside go-libp2p-pubsub's gossipsub router, as the router's hooks. Chunks travel as gossipsub messages, and holdings, offers and asks as message-id strings in gossipsub's control fields. An attached type writes each chunk's message per peer. A module of its own, experimental: it needs a go-libp2p-pubsub with the router's hooks (see Use). |

The bindings are modules of their own so that go-libp2p's requirements enter the builds of only the importers that use
one. The gossipsub binding (§4) needs the router's own state, which the hooks give it.

v0.3.0 moves the byte encoding from `seacast` to `wire`, with no forwards left in `seacast`: `Encode`, `Decode`,
`ReadFrame`, `ChunkID`, the message kinds, the encoding's errors and the chunks' sizes are now `wire`'s alone, so
their callers import `wire`. The messages and their types keep their names in `seacast`, as aliases of `wire`'s.

v0.4.0 changes `driver.Driver`'s `Do` and `Publish`, which take the caller's context first: a call whose context
ends before the node's goroutine takes it never runs, and returns the context's error. The node's own heartbeat now
ages and sweeps its state as a host's heartbeat does at its phases, so `HoldTTL`, `PushTTL`, `HaveTTL` and
`OfferTTL` act without `HostHeartbeat`, and a node keeps no record of a group its live window has passed, except one
it knows only from a peer's holding or filled only through another group's chunks. A type's `Verify` can answer
`VerdictIgnore`, which drops a chunk without a fault for its sender and takes it as the sender's answer; a later copy
is checked again. A binding's sender can say which chunks of a batch it left unwritten (`driver.SkippingSender`), and
their room goes back at once.

v0.5.0 adds the gossipsub binding, and what its node needs from the core, all as additions. A node keeps a standing
request, a WANT marked standing or one from a peer that declared the type, and answers it when the chunk is stored,
on every binding. `Config.KeepAsked` and `Node.Asked` let a binding take a chunk only as the answer to its own ask,
and `Config.WantGroupsPerPeer` bounds the groups not yet open that one peer's WANTs may name. A host may say whether a
linked peer that sent no JOIN counts as joined (`LinkJoins`), and which ids a peer said it doesn't want
(`UnwantedIDs`).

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

The node runs broadcast and sampling with one state machine, and most of its code serves both. What only sampling
needs is small today, since most of sampling (standing WANTs, coverage, routed requests, the repair sample) is
specified and not yet implemented. Its policy is meant for a package of its own when it lands.

## The node

v0.1.0 released the protocol's rules as functions that a binding calls with its own state. v0.2.0 adds a node that
runs those rules itself.

- **`Node`** (`NewNode`) holds the protocol's state for one node and applies its rules. It does no I/O: the
  binding calls it, from one goroutine, with what happened and when. Links come and go (`LinkUp`,
  `AttachQueue`, `LinkDown`), frames arrive (`Frame`, or `Begin` for a binding that hands over a frame's parts
  one by one), the application publishes (`Publish`), and the host's own validation reports back (`Admit`,
  `Validated`, `Delivered`). The node keeps its timers itself: the binding calls `Tick` at `Deadline`.
- **`Writer`** (`NewWriter`) is the node's outgoing side. It keeps one queue per link, applies the protocol's
  filter at the write (a chunk the peer holds is not sent, a settled probe is not written), shares the room the
  writes take, and reports each write's outcome, which the binding hands back to the node (`Written`). The
  binding's writer goroutines take batches from it (`Poll` or `Dispatch`, then `Finalize` and `Done`).
- **`Host`** is the binding's side: where the node's events go (`Event`), and a chunk's id (`ChunkID`). A host
  may also provide its own seen cache, chunk store and random draws, which replace the node's defaults. With a
  `Validator` it runs level 1 off the node's goroutine (the verdicts come back through `Verified`), and with a
  `DecodeWorker` it runs the decode there (the results come back through `Decoded`). The host's methods answer
  at once and never call back into the node.

v0.2.0 makes 28 of v0.1.0's rule functions internal, since the node now runs them. Eighteen names that SEACAST's own
bindings still use stay exported, marked experimental in the package doc. Every other name v0.1.0 exports is still
there with the same signature, and its interfaces have the same methods. What the node needed came as new names and
new struct fields.

## Status

This is research code. Until v1.0.0, any release may change the API.

## License

The library is licensed under the [GNU Lesser General Public License v3.0](https://www.gnu.org/licenses/lgpl-3.0.html)
or any later version (`COPYING.LESSER`), which builds on the GNU General Public License v3.0 (`COPYING`).

## Cite as

To cite SEACAST, cite the post that introduced it:

Csaba Kiraly. “SEACAST: fast, lean, sampled broadcast for Ethereum, with an executable spec and a formal model.”
ethresear.ch, 2026-10-21.
https://ethresear.ch/t/seacast-fast-lean-sampled-broadcast-for-ethereum-with-an-executable-spec-and-a-formal-model/26167

```bibtex
@misc{kiraly2026seacast,
  author       = {Csaba Kiraly},
  title        = {{SEACAST}: fast, lean, sampled broadcast for {Ethereum}, with an executable spec and a formal model},
  year         = {2026},
  month        = oct,
  howpublished = {\url{https://ethresear.ch/t/seacast-fast-lean-sampled-broadcast-for-ethereum-with-an-executable-spec-and-a-formal-model/26167}}
}
```

To cite this code, give its version:

Csaba Kiraly. “seacast-go: the core of SEACAST in Go.” v0.7.0, 2026-12-06. https://github.com/cskiraly/seacast-go

```bibtex
@software{kiraly2026seacastgo,
  author  = {Csaba Kiraly},
  title   = {seacast-go: the core of {SEACAST} in Go},
  version = {0.7.0},
  year    = {2026},
  month   = dec,
  url     = {https://github.com/cskiraly/seacast-go}
}
```

`CITATION.cff` holds both in the Citation File Format, with the post as the preferred citation.
