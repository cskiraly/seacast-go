// Package seacast is the core of SEACAST (Segmented, Encoded, Availability-sampled broadCAST), a
// protocol that gets Ethereum's objects to many nodes fast. It follows the specification's
// seacast.md: it holds the protocol's messages, its object types' parameters, and a node that runs
// its rules. It names no transport. A binding (seacast-bindings.md) carries the messages on a wire
// and calls the core; the core never names a binding's types.
//
// # The node
//
// A [Node] holds one node's protocol state and applies its rules. It does no I/O and starts no
// goroutine: the binding calls it from one goroutine, with each event and the time it happened.
// Links come and go ([Node.LinkUp], [Node.AttachQueue], [Node.LinkDown]), frames arrive
// ([Node.Frame], or [Node.Begin] for a binding that hands over a frame's parts one by one), and
// the application publishes ([Node.Publish]) a group's chunks, which it cut. For a host that
// validates chunks in a pipeline of its own, the node has a call for each of that pipeline's steps
// ([Node.Admit], [Node.Duplicate], [Node.Validated], [Node.PreDeliver], [Node.Delivered]). The
// node keeps its timers itself: the binding calls [Node.Tick] at [Node.Deadline].
//
// A [Writer] is the node's outgoing side. It keeps one queue per link, filters what it takes from a
// queue (see [WriterConfig]), and shares the room that the writes take. The binding takes batches
// from it and tells it of their writes ([Writer.Poll] or [Writer.Dispatch], [Writer.Finalize],
// [Writer.Done]), and hands each write's report back to the node ([Node.Written]).
//
// A [Host] is the binding's side of the node: where the node's events go, and a chunk's id. A host
// may also implement optional interfaces, which [NewNode] looks for once: among them its own seen
// cache ([SeenCache]), chunk store ([ChunkStore]) and random draws ([Draws]), which replace the
// node's defaults, and a [Validator] and a [DecodeWorker], which run a chunk's check and a group's
// decode off the node's goroutine. A [Registry] gives the node each object type it runs
// ([ObjectType]): its counts, how its chunks are checked and, with a [Decoder], how its groups
// decode.
//
// # Packages and bindings
//
// The messages, their ids and their encoding are package wire's. This package names the messages
// and the ids through aliases (a [Chunk] is a wire.Chunk); the encoding (wire.Encode, wire.Decode)
// it leaves to wire. Package driver runs a node and its writer on goroutines for a binding
// whose frames carry SEACAST's messages, as the libp2p stream binding and the Waggle binding do.
// The three bindings are modules of their own (bindings/stream, bindings/waggle and
// bindings/gossipsub), so that their libp2p requirements enter the builds only of the programs that
// require one.
// The gossipsub binding runs the node inside go-libp2p-pubsub's router, through router hooks that
// only a fork of go-libp2p-pubsub has so far; its package documentation says how to build with it.
//
// The node runs broadcast and sampling with one state machine. It keeps and answers standing
// requests, but most of a sampler's side (coverage, routed requests, the repair sample) is not yet
// implemented; sampling.go holds what only sampling needs today.
//
// # Rule functions (experimental)
//
// A binding drives the protocol through [Node] and [Writer]. A few of the node's rules are also
// exported as functions, with the types they take, for SEACAST's own bindings and research:
// [PaceStale], [Pick], [Rarest], [Projected], [RankPush], [ChoosePush], [GuardFails], [Known],
// [WantsFromMe], [ForwardCandidates], [RetryOffer] and [OwedOffer]; [PeerHoldings], [Pushes],
// [PushChoice], [RetryEnv], [Asks] and [EntryKind]. They carry no compatibility promise: each may
// change or be removed in any release.
package seacast
