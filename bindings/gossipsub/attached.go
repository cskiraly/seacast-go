package gossipsub

import (
	"slices"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"

	seacast "github.com/cskiraly/seacast-go"
)

// Attached is an object type whose chunks the driver neither encodes nor decodes with package wire:
// the type gives each chunk's message data per peer, and reads each message on its topic.
// gattaca-com/pq-silver's aggregates are one: a message's data is the snappy-compressed attachment,
// written per peer (an aggregator's claim, or nothing), followed by the chunk's frame. The type's
// offers, asks and holdings are §4's strings, as any type's. The methods run on the router's loop.
type Attached interface {
	// Write is chunk c, from the node's store, as the data of the message written to p now. ok false:
	// c is not written to p, and the node is not told.
	Write(p peer.ID, c seacast.Chunk) (data []byte, ok bool)
	// Read is the chunk p sent as a message's data, for the node; it must not keep data. Where the
	// data names a group, c.Group is that group, admitted or not, and the driver tells the type of it
	// (Told). admit false with a nil error drops the chunk without a fault. An error drops it too,
	// and the router charges p for an invalid message.
	Read(p peer.ID, data []byte) (c seacast.Chunk, admit bool, err error)
	// Offerable says whether an offer of g may go out now. An offer it refuses is not sent.
	Offerable(g seacast.GroupID) bool
	// Told is the driver's word that p has g: p sent a chunk of it (any copy) or a holding of it.
	Told(g seacast.GroupID, p peer.ID)
	// Places says whether key, in a WANT or a holding, names one of the type's groups. A WANT and a
	// holding carry a group's key and no topic (§4): a key that exactly one attached type places is
	// that type's, and any other is Config.KeyType's.
	Places(key [32]byte) bool
	// ChunkID is c's id on topic: the node's seen cache's key, and the message id gossipsub's peers
	// compute for it. One id per chunk, whichever peer it came from and whatever attachment it
	// carried.
	ChunkID(topic string, c seacast.Chunk) (string, error)
}

// LinkAware is an Attached type that is told when a peer may lack what the type wrote to it: at each
// new link to the peer (PeerUp), before anything is written on it, and when a write to the peer
// failed or was aborted, whichever types' chunks it carried. What was written to the peer on an
// earlier link, or in a write that failed, may not have reached it. A type that writes something to
// a peer once, such as a claim with the group's first chunk, writes it again after Linked; a notice
// that was not needed costs only that. Linked runs on the router's loop.
//
// Linked covers the sender's side only. A message the peer's router dropped on arrival, as a router
// does when its peer gater throttles the sender, is not reported.
type LinkAware interface {
	Linked(p peer.ID)
}

// tellLinked tells each attached type that is LinkAware that p may lack what it wrote to p.
func (d *Driver) tellLinked(p peer.ID) {
	for _, at := range d.attachedTypes {
		if la, ok := d.cfg.Attached[at].(LinkAware); ok {
			la.Linked(p)
		}
	}
}

// chunkRef names one chunk value the node holds: its group and index, and its data's first byte.
// The node hands level 1 the value Message gave it, so the driver finds a copy's arrival by it.
type chunkRef struct {
	g     seacast.GroupID
	index uint32
	data  *byte
	n     int
}

func refOf(c seacast.Chunk) chunkRef {
	r := chunkRef{g: c.Group, index: c.Index, n: len(c.Data)}
	if len(c.Data) > 0 {
		r.data = &c.Data[0]
	}
	return r
}

// arrival is a copy as it came: its sender and its message.
type arrival struct {
	from peer.ID
	msg  *pb.Message
}

// typeOf is the type whose group key names in a WANT or a holding: the one attached type that
// places it, else KeyType.
func (d *Driver) typeOf(key [32]byte) seacast.TypeID {
	t, n := d.cfg.KeyType, 0
	for _, at := range d.attachedTypes {
		if d.cfg.Attached[at].Places(key) {
			t, n = at, n+1
		}
	}
	if n != 1 {
		return d.cfg.KeyType
	}
	return t
}

// sortedTypes is the types of m, in their numbers' order.
func sortedTypes(m map[seacast.TypeID]Attached) []seacast.TypeID {
	out := make([]seacast.TypeID, 0, len(m))
	for t := range m {
		out = append(out, t)
	}
	slices.Sort(out)
	return out
}
