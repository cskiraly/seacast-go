// Package gossipsub is SEACAST's gossipsub binding (seacast-bindings.md §4): seacast-lite.md's wire
// (its §2), on which chunks travel as gossipsub messages, and holdings, offers and asks travel as
// message-id strings inside gossipsub's existing control fields. Nothing in it adds a protobuf field
// or a gossipsub message type.
//
// A [Driver] runs a node on gossipsub's router, as the router's hooks (go-libp2p-pubsub's
// RouterHooks): the node's topics' messages and control entries are the node's, the relations are
// the topics' meshes, and the node and its writers run on the router's event loop.
//
// The strings' codec:
//   - a [HaveBitmap] in an IDONTWANT is a holding, at version 1 or 4; in an IHAVE it is an offer, at
//     version 1;
//   - a [WantIndex] in an IWANT is an ask by index, at version 4;
//   - a [MessageID] is a payload chunk's structured message id, whose content id is [AltairID].
//
// The strings name a group by its 32-byte key, seacast-lite.md §2's group key, which is the whole id
// of a payload group (wire.GroupID's Key, at type 0 and index 0). How they name a column's or a row's
// group is left open by §4.
package gossipsub
