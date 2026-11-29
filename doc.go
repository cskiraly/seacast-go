// Package seacast is SEACAST's binding-neutral core (seacast.md): its messages, its object
// types' parameters, and, as the extraction proceeds, the node that runs its rules. A binding
// (seacast-bindings.md) carries the messages on a wire and calls the core; the core never
// names a binding's types. The gossipsub binding lives in the package that imports this one
// (go-libp2p-pubsub's seacast_*.go), so this package imports nothing of it.
//
// # Rule functions (experimental)
//
// A binding drives the protocol through [Node] and [Writer]. A few of the node's rules are also
// exported as functions, with the types only they take, for SEACAST's own bindings and research:
// [PaceStale], [Pick], [Rarest], [Projected], [RankPush], [ChoosePush], [GuardFails], [Known],
// [WantsFromMe], [ForwardCandidates], [RetryOffer] and [OwedOffer]; [PeerHoldings], [Pushes],
// [PushChoice], [RetryEnv], [Asks] and [EntryKind]. They carry no compatibility promise: each may
// change or be removed in any release.
package seacast
