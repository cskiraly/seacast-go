// Package wire holds SEACAST's messages and ids (seacast.md §2, §3) and their byte encoding
// (seacast-bindings.md §1), with the libp2p stream binding's frame (§2.2).
//
// The node (package seacast) runs the protocol's rules on these messages, and names them through
// aliases: a seacast.Chunk is a wire.Chunk. A binding that carries the encoding, such as the libp2p
// stream binding or the Waggle binding, encodes what the node's writer hands it with [Encode] or
// [AppendFrame], and decodes what it reads with [Decode] or [ReadFrame] before handing it to the
// node. The gossipsub binding carries the messages in gossipsub's own fields and doesn't use the
// encoding.
//
// A message is a value of one of the types [Join], [Graft], [Prune], [Have], [Want], [Chunk] and
// [Evidence], never a pointer to one.
//
// The encoding of the messages without a chunk, and the frame, are shared by broadcast and
// sampling. Of the two chunk kinds, the payload's (payload.go) is broadcast's alone, and a cell's
// with its header and [IDCell] (cell.go) is sampling's alone.
package wire
