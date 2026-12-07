package seacast

// Decoder is an object type's level 2 (§4.6's T.decode). Decode is called on the core's goroutine
// with the chunks the node holds, in index order, takes there whatever it needs of its own state,
// and returns the work, run off that goroutine. The work decodes the group from the held chunks.
// Done, its result gives the group's chunks (the node stores those it doesn't hold, and may be given
// all of them) and the object they make (§4.6's payload_of(whole)), which the node hands its host in
// EventDecoded. Failed, the group cannot be decoded. The held chunks are the node's: the work reads
// them and changes none.
type Decoder interface {
	Decode(g GroupID, held []IndexedChunk) func() DecodeResult
}
