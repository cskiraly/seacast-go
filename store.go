package seacast

// CellStore is what the core asks of an object type's store, over chunks: filled at ACCEPT and
// with the node's own chunks, asked when the binding's cache has let a chunk go (§4.7). The
// gossipsub binding's store holds pubsub messages and stays beside this one until the core's
// state moves, which brings the conversion.
type CellStore interface {
	// Put keeps a chunk under its group and index: an accepted one, or the node's own.
	Put(c Chunk)
	// Get is the chunk held under (g, index), if any.
	Get(g GroupID, index uint32) (Chunk, bool)
}

// Decoder is an object type's level 2 (§4.6's T.decode). Decode is called on the core's goroutine
// with the indices held, takes there whatever it needs of its own state, and returns the work, run
// off that goroutine: from the held chunks, the missing ones, or ok false when the group cannot be
// decoded.
type Decoder interface {
	Decode(g GroupID, held []uint32) func() (chunks map[uint32]Chunk, ok bool)
}
