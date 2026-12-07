# seacast-go

The core of SEACAST in Go: the protocol's messages, its object types' parameters, and a node that runs its rules,
with three bindings that carry it over libp2p.

SEACAST (Segmented, Encoded, Availability-sampled broadCAST) is a protocol for getting Ethereum's objects to many
nodes fast, from an execution payload to a single vote. The source of an object cuts it into chunks, as few as one for
a small object, and commits to them in the object's id, so that a node can check each chunk on its own; it can also
compress the object and add coded chunks. A node that forwards passes a chunk on once it has checked it, without
waiting for the whole object: it pushes the chunk to some of its peers and announces it to others. A node asks its
peers for the chunks it misses. The same protocol serves broadcast, where every node needs the whole object, and
sampled diffusion, where a node needs only its columns, rows or cells.

The protocol is specified in [seacast-spec](https://github.com/cskiraly/seacast-spec). This code follows its
`seacast.md` at v0.12.0, and one rule added after that release, in commit `764031b`: a connection's close counts as
the window's timeout of each copy still in flight on it (§4.7).

## Status

This is research code. Until v1.0.0, any release may change the API. [CHANGELOG.md](CHANGELOG.md) says what each
release changed.

## Install

```
go get github.com/cskiraly/seacast-go
```

```go
import "github.com/cskiraly/seacast-go" // package seacast
```

The module needs Go 1.26.0 or later. Outside the standard library, the core imports only `github.com/golang/snappy`,
and its tests also import `github.com/multiformats/go-varint`.

## Bindings

A binding carries SEACAST's messages on a wire and calls the core. Each binding is a module of its own, so that
go-libp2p's requirements enter the builds of only the programs that use one.

| Module | Binding (`seacast-bindings.md`) | What it does |
|---|---|---|
| `bindings/stream` | §2, the libp2p stream binding | Runs the protocol on a libp2p stream of its own, `/seacast/2.0.0`. |
| `bindings/waggle` | §3, the Waggle binding | Carries SEACAST's encoding in Waggle's `ObjectPieces`, by default a topic per object type, on [go-waggle](https://github.com/sukunrt/go-waggle). Experimental: it runs the payload alone, one other type on a node without relations, or several types on a node with relations (its `Config.Types` says what each needs), and go-waggle's API limits its recovery from a failed write (see its package documentation). |
| `bindings/gossipsub` | §4, the gossipsub binding | Runs the node inside go-libp2p-pubsub's gossipsub router. Chunks travel as gossipsub messages, and holdings, offers and asks as message ids in gossipsub's control fields. Experimental, and it needs a fork of go-libp2p-pubsub (below). |

Pick the binding by what your program runs already. The stream binding needs only a libp2p host. The Waggle binding
is for a program that runs Waggle. The gossipsub binding is for a program that runs gossipsub and can take the fork.
Add the one you pick:

```
go get github.com/cskiraly/seacast-go/bindings/stream
go get github.com/cskiraly/seacast-go/bindings/waggle
```

### The gossipsub binding needs a `replace`

The gossipsub binding runs the node through router hooks (`RouterHooks`) that no go-libp2p-pubsub release has yet.
A fork adds them to upstream v0.19.0. Go ignores the `replace` directives of the modules your build requires, so the
binding's own `replace` does not reach your build. Add the same line to your go.mod, or to your go.work if you build in
a workspace, first:

```
replace github.com/libp2p/go-libp2p-pubsub => github.com/cskiraly/go-libp2p-pubsub v0.17.1-0.20261130221020-de8231cf19c3
```

Then add the binding:

```
go get github.com/cskiraly/seacast-go/bindings/gossipsub
```

Without the `replace`, the build fails with errors such as `undefined: pubsub.RouterHooks` and `undefined:
pubsub.HookHandle`.

## How the pieces fit

The root package `seacast` holds the node. It does no I/O and names no transport:

- **`Node`** (`NewNode`) holds the protocol's state for one node and applies its rules. The binding calls it from one
  goroutine, with what happened and when. Links come and go (`LinkUp`, `AttachQueue`, `LinkDown`), frames arrive
  (`Frame`, or `Begin` for a binding that hands over a frame's parts one by one), and the application publishes
  (`Publish`). For a host that validates chunks in a pipeline of its own, with its own seen cache, the node has a
  call for each of that pipeline's steps (`Admit`, `Duplicate`, `Validated`, `PreDeliver`, `Delivered`; each one's
  documentation says when it applies). The node keeps its timers itself: the binding calls `Tick` at `Deadline`.
- **`Writer`** (`NewWriter`) is the node's outgoing side. It keeps one queue per link, filters what it takes from a
  queue (`WriterConfig` and the `Writer` methods' documentation say what it drops), shares the room the writes take,
  and reports each write's outcome, which the binding hands back to the node (`Written`). The binding takes batches
  from it and tells it of their writes (`Poll` or `Dispatch`, `Finalize`, `Done`; see each method).
- **`Host`** is the binding's side: where the node's events go (`Event`), and a chunk's id (`ChunkID`). A host may
  also provide its own seen cache, chunk store and random draws, which replace the node's defaults. With a
  `Validator` it runs level 1 off the node's goroutine (the verdicts come back through `Verified`), and with a
  `DecodeWorker` it runs the decode there (the results come back through `Decoded`). The host's methods answer at
  once and never call back into the node.

The application gives the node its object types (a `Registry` of `ObjectType`s: each type's counts, how its chunks
are checked and, with a `Decoder`, how its groups decode) and, to publish, a group's chunks in order
(`PublishInput`). Cutting an object into chunks and committing to them is the application's: `Publish` holds the
chunks it is given, in index order, and sends them on, and the type checks the chunks the node receives from peers.

The package's example (`example_test.go`, shown on pkg.go.dev) puts these pieces together and runs as pasted. It
defines an object type of its own and a registry. It joins two nodes by one in-memory link and runs a binding's loop:
the writer's batches go to the peer as frames, the writer's reports and the decodes' results go back to the node,
and the timers fire at their deadlines. One node publishes a text, and the other decodes it.

Two more packages sit beside it. Package `wire` holds the messages, their ids and their byte encoding
(`seacast-bindings.md` §1), with the libp2p stream binding's frame (§2.2); `seacast` names the messages through
aliases, so a `seacast.Chunk` is a `wire.Chunk`. Package `driver` runs a node and its writer on goroutines, for a
binding whose frames carry SEACAST's messages, as the stream and Waggle bindings do: it keeps the node's goroutine and
timers, and a writer goroutine per link, and the binding gives it links and the messages it reads.

The node runs broadcast and sampling with one state machine, and most of its code serves both. A node keeps and
answers standing requests, but most of a sampler's side (coverage, routed requests, the repair sample after a verified
claim) is specified and not yet implemented, so what only sampling needs is small today; the root's `sampling.go`
holds it.

The [package documentation](https://pkg.go.dev/github.com/cskiraly/seacast-go) has the details.

## Read more

- [SEACAST: fast, lean, sampled broadcast for Ethereum, with an executable spec and a formal
  model](https://ethresear.ch/t/seacast-fast-lean-sampled-broadcast-for-ethereum-with-an-executable-spec-and-a-formal-model/26167),
  the post on ethresear.ch that introduced SEACAST (2026-10-21).
- [The same text, kept current](https://notes.ethereum.org/@cskiraly/seacast), with the results added since.
- [The specification](https://github.com/cskiraly/seacast-spec), with the simulator that runs it and its formal
  models.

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

Csaba Kiraly. “seacast-go: the core of SEACAST in Go.” v0.8.0, 2026-12-07. https://github.com/cskiraly/seacast-go

```bibtex
@software{kiraly2026seacastgo,
  author  = {Csaba Kiraly},
  title   = {seacast-go: the core of {SEACAST} in Go},
  version = {0.8.0},
  year    = {2026},
  month   = dec,
  url     = {https://github.com/cskiraly/seacast-go}
}
```

`CITATION.cff` holds both in the Citation File Format, with the post as the preferred citation.
