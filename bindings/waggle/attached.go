package waggle

import (
	"errors"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
)

// Attached is an object type whose chunks the binding neither encodes nor decodes with package wire:
// the type gives each chunk's wire form per peer, and reads each received one. gattaca-com/pq-silver's
// aggregates are one. A chunk of an attached type is one ObjectPieces whose objectID is its group id,
// whose piecesMetadata is the chunk kind byte (wire.KindPayloadChunk, 0x06) followed by the
// attachment the type writes (an aggregator's claim, or nothing), and whose pieces are what the type
// writes (its frame, compressed). Every other message of the type is §3's, as for any type. The
// methods run on the binding's readers and senders at once.
type Attached interface {
	// Write is chunk c, from the node's store, as written to p now: the attachment after the kind
	// byte, and the pieces. ok false, or no pieces: c is not written to p, and its room in the
	// node's window goes back at once, as at its timeout (driver.SkippingSender).
	Write(p peer.ID, c seacast.Chunk) (attachment, pieces []byte, ok bool)
	// Read is the chunk of group g that p sent with attachment and pieces, for the node; it must not
	// keep either slice. admit false with a nil error drops the chunk without a fault. An error drops
	// it too, and one that is wire.ErrViolation is reported to Config.Violation.
	Read(p peer.ID, g seacast.GroupID, attachment, pieces []byte) (c seacast.Chunk, admit bool, err error)
	// Offerable says whether an offer of g may go out now. An offer it refuses is not sent.
	Offerable(g seacast.GroupID) bool
	// Told is the binding's word that p has g: p sent a chunk of it (any copy, before Read) or a
	// holding of it.
	Told(g seacast.GroupID, p peer.ID)
	// ChunkID is c's id, the key of the node's seen cache, for a chunk of the type: one id per chunk,
	// whichever peer it came from and whatever attachment it carried (driver.Config.ChunkID).
	ChunkID(c seacast.Chunk) (string, error)
}

// LinkAware is an Attached type that is told when a peer may lack what the type wrote to it: at each
// new link to the peer, before anything is written on it, and when a message to the peer was not
// handed to Waggle, whichever type it was of. What was written to the peer on an earlier link may
// not have reached it: a link fails with its writes queued, or Waggle replaces its stream. A type
// that writes something to a peer once, such as a claim with the group's first chunk, writes it
// again after Linked; a notice that was not needed costs only that.
type LinkAware interface {
	Linked(p peer.ID)
}

// tellLinked tells each attached type that is LinkAware that p may lack what it wrote to p.
func (b *Binding) tellLinked(p peer.ID) {
	for _, a := range b.cfg.Attached {
		if la, ok := a.(LinkAware); ok {
			la.Linked(p)
		}
	}
}

// chunkIDFunc is driver.Config.ChunkID's type.
type chunkIDFunc = func(seacast.Chunk) (string, error)

// chunkIDs is the driver's ChunkID with the attached types': each attached type's own, and the
// driver's for every other type (inner, or wire.ChunkID).
func chunkIDs(attached map[seacast.TypeID]Attached, inner chunkIDFunc) chunkIDFunc {
	if inner == nil {
		inner = wire.ChunkID
	}
	return func(c seacast.Chunk) (string, error) {
		if a := attached[c.Group.Type()]; a != nil {
			return a.ChunkID(c)
		}
		return inner(c)
	}
}

// maxFrameLen is the longest message the binding reads on its type topics: Config.MaxFrameLen, and
// at least wire.MaxFrameLen.
func (b *Binding) maxFrameLen() int { return max(b.cfg.MaxFrameLen, wire.MaxFrameLen) }

// errOtherGroup is an attached type's Read that gave a chunk of another group than the one received.
var errOtherGroup = errors.New("waggle: an attached type read a chunk of another group")

// encode is m as one ObjectPieces to p, and the object type whose topic carries it: Encode's, or for
// a chunk of an attached type what its Write gives. A nil ObjectPieces with a nil error is a message
// not written to p: a chunk its type does not write, or an offer its type refuses.
func (b *Binding) encode(p peer.ID, m wire.Message) (*pb.ObjectPieces, seacast.TypeID, error) {
	if b.eip != nil {
		op, err := b.eip.encode(p, m)
		return op, b.eip.t, err
	}
	switch m := m.(type) {
	case wire.Chunk:
		if a := b.cfg.Attached[m.Group.Type()]; a != nil {
			att, pieces, ok := a.Write(p, m)
			if !ok || len(pieces) == 0 {
				return nil, 0, nil
			}
			md := append([]byte{byte(wire.KindPayloadChunk)}, att...)
			return &pb.ObjectPieces{ObjectID: []byte(m.Group), PiecesMetadata: md, Pieces: pieces}, m.Group.Type(), nil
		}
	case wire.Have:
		if a := b.cfg.Attached[m.Group.Type()]; a != nil && m.Offer && !a.Offerable(m.Group) {
			return nil, 0, nil
		}
	}
	return Encode(m)
}

// decode is the message op carries, read from p on a topic of type t: Decode's, or for a chunk of an
// attached type its Read's. skip is a chunk its type did not admit, dropped without a fault. An
// attached type's chunks come in its own kind only: a chunk of another kind on its topic is a
// violation. An attached type is told of each chunk of it p sends, before Read, and of each holding.
func (b *Binding) decode(p peer.ID, t seacast.TypeID, op *pb.ObjectPieces) (m wire.Message, skip bool, err error) {
	a := b.cfg.Attached[t]
	md := op.GetPiecesMetadata()
	if a == nil || len(md) == 0 || wire.Kind(md[0]) != wire.KindPayloadChunk {
		m, err := decodeWithin(t, op, b.maxFrameLen())
		if err != nil || a == nil {
			return m, false, err
		}
		switch m := m.(type) {
		case wire.Chunk: // a chunk of another kind would pass the type by
			return nil, false, wire.ErrViolation
		case wire.Have:
			if !m.Offer {
				a.Told(m.Group, p)
			}
		}
		return m, false, nil
	}
	if len(md)+len(op.GetPieces()) > b.maxFrameLen() || len(op.GetPieces()) == 0 {
		return nil, false, wire.ErrViolation
	}
	g := seacast.GroupID(op.GetObjectID())
	if !g.Valid() || g.Type() != t {
		return nil, false, ErrMismatch
	}
	a.Told(g, p)
	c, admit, err := a.Read(p, g, md[1:], op.GetPieces())
	switch {
	case err != nil:
		return nil, false, err
	case !admit:
		return nil, true, nil
	case c.Group != g:
		return nil, false, errOtherGroup
	}
	return c, false, nil
}
