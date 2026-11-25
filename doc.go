// Package seacast is SEACAST's binding-neutral core (seacast.md): its messages, its object
// types' parameters, and, as the extraction proceeds, the node that runs its rules. A binding
// (seacast-bindings.md) carries the messages on a wire and calls the core; the core never
// names a binding's types. The gossipsub binding lives in the package that imports this one
// (go-libp2p-pubsub's seacast_*.go), so this package imports nothing of it.
package seacast
