package waggle

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
)

// WireFormat is the message format a binding writes and reads on its topics.
type WireFormat uint8

const (
	// WireSEACAST is seacast-bindings.md §3's: each message in package wire's encoding, one per
	// ObjectPieces.
	WireSEACAST WireFormat = iota
	// WireEIP8529 is EIP-8529's: an ObjectPieces names its object by the type's objectID
	// (ObjectIDs), carries a ProofChunkMetadata (Metadata) and a chunk's pieces, either or both,
	// and nothing else. A node runs one attached type alone, without relations, with no control
	// topic: a peer's stream of the topic stands for its JOIN and GRAFT, as Waggle's subscription
	// does. A HAVE, an offer or a holding alike, is written as the union of every have told to the
	// peer; a WANT as a request with that union; a chunk as its pieces. JOIN, GRAFT, PRUNE, a
	// standing WANT and a probe have no form and are not written (EIP8529Counts.Unwritten).
	WireEIP8529
)

// ErrWire is a Config whose Wire the binding can't run: an unknown format, or WireEIP8529 on a node
// that runs other than one type alone, without relations and with SplitNone, attached to a type
// that implements ObjectIDs.
var ErrWire = errors.New("waggle: a Wire the binding can't run")

// ErrIgnore is an ObjectIDs error that drops a message without a fault (EIP-8529's IGNORE).
var ErrIgnore = errors.New("waggle: message ignored")

// ObjectIDs is an attached type whose messages go in EIP-8529's format (WireEIP8529): it names each
// group by the objectID of its object and gives the group a well-formed message's objectID names.
// Write gives no attachment, and Read gets none. Told for a piece comes after Read, and only when
// Read returned no error, so a piece the type can't read tells it nothing of p. Its methods run on
// the binding's readers and senders at once.
type ObjectIDs interface {
	Attached
	// ObjectID is the objectID of g; false if g has none, and then nothing of g is written.
	ObjectID(g seacast.GroupID) ([]byte, bool)
	// Parse checks the shape of a received message's objectID and pieces (lengths, compression
	// bounds, encoding), recording nothing; pieces is empty for a message without a chunk. Its
	// bounds are the message's size limit. An error is wire.ErrViolation or ErrIgnore.
	Parse(objectID, pieces []byte) error
	// Group is the group a well-formed message's objectID names, with the type's rules per sender,
	// which may record p's id. An error is wire.ErrViolation or ErrIgnore.
	Group(p peer.ID, objectID []byte) (seacast.GroupID, error)
	// Live says whether g is still tracked, to EIP-8529's deadline. The binding forgets what it
	// keeps of g, and writes nothing more of it, once it isn't.
	Live(g seacast.GroupID) bool
	// Take is Read in two steps, which the binding uses in its place: the chunk of g that p sent
	// with pieces, after the type's checks, recording nothing, and keep, nil if there is nothing to
	// record, which records what the piece brings (a header to check, p as holding the header).
	// EIP-8529 keeps a header only if the chunk it came with passes every check, so the binding
	// calls keep only once the message stands and its chunk isn't one p sent before, and before
	// the node sees the chunk.
	Take(p peer.ID, g seacast.GroupID, pieces []byte) (c seacast.Chunk, admit bool, keep func(), err error)
}

// MaxPieces is the chunks a ProofChunkMetadata has room for: indices 0 to 63.
const MaxPieces = 64

// MetadataLen is the length of a ProofChunkMetadata: two Bitvector[64].
const MetadataLen = 2 * MaxPieces / 8

// Metadata is EIP-8529's ProofChunkMetadata: bit i of each field is chunk i.
type Metadata struct {
	Have    uint64 // the chunks the sender holds, verified
	Request uint64 // the chunks the sender asks the receiver for
}

// Bytes is m as written: have and then request, each eight bytes, little-endian.
func (m Metadata) Bytes() []byte {
	b := binary.LittleEndian.AppendUint64(make([]byte, 0, MetadataLen), m.Have)
	return binary.LittleEndian.AppendUint64(b, m.Request)
}

// ParseMetadata reads a ProofChunkMetadata: exactly MetadataLen bytes, else wire.ErrViolation.
func ParseMetadata(b []byte) (Metadata, error) {
	if len(b) != MetadataLen {
		return Metadata{}, fmt.Errorf("%w: waggle: a ProofChunkMetadata of %d bytes", wire.ErrViolation, len(b))
	}
	return Metadata{Have: binary.LittleEndian.Uint64(b), Request: binary.LittleEndian.Uint64(b[8:])}, nil
}

// pieceBits is b as a Bitvector[64]; false if it names an index past 63.
func pieceBits(b wire.Bits) (uint64, bool) {
	t := b.Trim()
	if len(t) > 8 {
		return 0, false
	}
	var le [8]byte
	copy(le[:], t)
	return binary.LittleEndian.Uint64(le[:]), true
}

// bitsOf is a Bitvector[64] as package wire's bits.
func bitsOf(v uint64) wire.Bits {
	return wire.Bits(binary.LittleEndian.AppendUint64(nil, v)).Trim()
}

// EIP8529Counts is what a binding running WireEIP8529 counted.
type EIP8529Counts struct {
	// Unwritten is the node's messages the format has no form for: JOIN, GRAFT, PRUNE, a standing
	// WANT, a probe, an index past 63, or a group with no objectID.
	Unwritten uint64
	// SentBefore is the chunks not written to a peer because they were written to it before.
	SentBefore uint64
	// Shrunk is the haves that lacked a chunk the peer announced on the same connection, as far as
	// the binding can tell (eipPeer), and ShrunkAcross those that lacked one it announced only on an
	// earlier connection. Each is a violation instead with Config.EIP8529Rejects.
	Shrunk, ShrunkAcross uint64
	// Repeated is the chunks the peer had sent on the same connection, and RepeatedAcross those it
	// had sent only on an earlier one: dropped, or a violation with Config.EIP8529Rejects.
	Repeated, RepeatedAcross uint64
	// Requested is the requests that named a chunk the peer announced or sent on the same
	// connection, and RequestedAcross those that named one only of an earlier connection. Each is a
	// violation instead with Config.EIP8529Rejects. A request of a chunk the same message announces
	// or carries is a violation either way.
	Requested, RequestedAcross uint64
}

// EIP8529Counts is what b counted of WireEIP8529; zero with another format.
func (b *Binding) EIP8529Counts() EIP8529Counts {
	e := b.eip
	if e == nil {
		return EIP8529Counts{}
	}
	return EIP8529Counts{Unwritten: e.unwritten.Load(), SentBefore: e.sentBefore.Load(),
		Shrunk: e.shrunk.Load(), ShrunkAcross: e.shrunkAcross.Load(),
		Repeated: e.repeated.Load(), RepeatedAcross: e.repeatedAcross.Load(),
		Requested: e.requested.Load(), RequestedAcross: e.requestedAcross.Load()}
}

// eipWire is a binding's EIP-8529 state: per peer and group, what it told and sent the peer and what
// the peer told and sent it, and the union of what it told every peer.
type eipWire struct {
	t       seacast.TypeID
	ids     ObjectIDs
	rejects bool // Config.EIP8529Rejects

	// hand is held around each hand-off to Waggle (handoff), so that the hand-offs to a peer are in
	// the order Waggle takes them: go-waggle's Topic.SendMessage passes each message to the topic's
	// loop, one at a time, and the loop writes them on the peer's stream in that order. Across a
	// stream that replaces another (a new connection), the peer can still read some of the old
	// stream's after the new one's first: go-waggle resets the old stream without waiting for its
	// writer. hand is taken before mu, and the readers never take it. The sweep takes it too, so that
	// it never drops a group's records while a hand-off of the group is between its Live check and
	// its send.
	hand  sync.Mutex
	mu    sync.Mutex
	peers map[peer.ID]*eipPeer
	// ours is what the node is known to hold: every have and chunk it wrote, to any peer, and every
	// chunk of a group it decoded, until the group expires in the core (EventExpired).
	ours map[seacast.GroupID]uint64
	// gone is the groups the core expired that the sweep hasn't dropped yet: ours doesn't take them
	// again, so that a chunk of one written after the core's expiry (its writer popped it before)
	// doesn't announce the group again.
	gone map[seacast.GroupID]bool

	unwritten, sentBefore                         atomic.Uint64
	shrunk, repeated, requested                   atomic.Uint64
	shrunkAcross, repeatedAcross, requestedAcross atomic.Uint64
}

// eipPeer is what eipWire keeps of one peer.
//
// What the node told and sent the peer (told, sent) is kept per peer until the group is no longer
// Live, across relinks and reconnects, as sukunrt's go-waggle woof package keeps it: EIP-8529 says
// a node MUST NOT send a peer a chunk it sent the peer before, and a peer that kept what it heard
// from us REJECTs a have that drops a chunk.
//
// What the peer told and sent the node is kept twice: across connections (heard, got) and since the
// last connection event of the peer's (heardConn, gotConn). A have that drops a chunk, a repeated
// chunk, and a request of a chunk the peer announced or sent are EIP-8529's REJECTs. By default the
// binding counts them, as within the connection or only across (EIP8529Counts), and drops the
// repeated chunk; Config.EIP8529Rejects makes them violations. A request of a chunk the same
// message announces or carries needs no history, and is a violation either way.
//
// They are not REJECTs by default because the binding can't tell which connection a message came
// on, and an honest peer would be REJECTed for what the binding guessed. EIP-8529 doesn't say
// whether its rules per sender span connections: gattaca-com/pq-silver resets what it keeps of a
// peer at each close (Store::peer_gone), so its next have can lack chunks it announced before, while
// sukunrt's woof package keeps everything per peer. So the binding keeps the rules per connection,
// and the Conn sets start again at each of libp2p's reports that a connection to the peer opened or
// closed (Binding.Run's notifiee), whatever connections are left: go-waggle's ReceiveMessage gives
// the peer alone, and the binding's links follow its own sending side. A replacement that comes up
// before the old connection closes, and overlapping connections, start a new record too. But
// go-waggle resets a peer's old receive stream only when the peer's new stream arrives
// (handleReceiveStreamLoop), so after the report the old stream can still deliver: an old have read
// then would make the peer's first have on the new connection look like a shrink within it. A
// ReceiveMessage that named the stream a message came on would make the Conn sets exact.
//
// handed is the part of sent that was handed to Waggle (handoff): it is never released.
type eipPeer struct {
	told, sent, handed             map[seacast.GroupID]uint64
	heard, got, heardConn, gotConn map[seacast.GroupID]uint64
}

func newEIPWire(t seacast.TypeID, ids ObjectIDs, rejects bool) *eipWire {
	return &eipWire{t: t, ids: ids, rejects: rejects, peers: map[peer.ID]*eipPeer{},
		ours: map[seacast.GroupID]uint64{}, gone: map[seacast.GroupID]bool{}}
}

// peer is p's state, made if new. e.mu is held.
func (e *eipWire) peer(p peer.ID) *eipPeer {
	pe := e.peers[p]
	if pe == nil {
		pe = &eipPeer{told: map[seacast.GroupID]uint64{}, sent: map[seacast.GroupID]uint64{},
			handed: map[seacast.GroupID]uint64{}, heard: map[seacast.GroupID]uint64{},
			got: map[seacast.GroupID]uint64{}, heardConn: map[seacast.GroupID]uint64{},
			gotConn: map[seacast.GroupID]uint64{}}
		e.peers[p] = pe
	}
	return pe
}

// connection is libp2p's report that a connection to p opened or closed: what p tells and sends from
// now on is a new connection's.
func (e *eipWire) connection(p peer.ID) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if pe := e.peers[p]; pe != nil {
		clear(pe.heardConn)
		clear(pe.gotConn)
	}
}

// sweep forgets every group that is no longer Live.
func (e *eipWire) sweep() {
	e.mu.Lock()
	groups := make([]seacast.GroupID, 0, len(e.ours))
	seen := map[seacast.GroupID]bool{}
	add := func(m map[seacast.GroupID]uint64) {
		for g := range m {
			if !seen[g] {
				seen[g] = true
				groups = append(groups, g)
			}
		}
	}
	add(e.ours)
	for g := range e.gone {
		if !seen[g] {
			seen[g] = true
			groups = append(groups, g)
		}
	}
	for _, pe := range e.peers {
		add(pe.told)
		add(pe.sent)
		add(pe.heard)
		add(pe.got)
	}
	e.mu.Unlock()
	var gone []seacast.GroupID
	for _, g := range groups {
		if !e.ids.Live(g) {
			gone = append(gone, g)
		}
	}
	if len(gone) == 0 {
		return
	}
	e.hand.Lock() // a hand-off past its Live check sends with the records it found
	defer e.hand.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, g := range gone {
		delete(e.ours, g)
		delete(e.gone, g)
		for _, pe := range e.peers {
			for _, m := range []map[seacast.GroupID]uint64{pe.told, pe.sent, pe.handed, pe.heard, pe.got, pe.heardConn, pe.gotConn} {
				delete(m, g)
			}
		}
	}
	for p, pe := range e.peers {
		if len(pe.told)+len(pe.sent)+len(pe.heard)+len(pe.got) == 0 {
			delete(e.peers, p)
		}
	}
}

// encode is m as one ObjectPieces to p in EIP-8529's format; nil with a nil error is a message not
// written to p. A chunk's encode reserves it in sent[p][g]: the sender releases it if the
// ObjectPieces doesn't reach Waggle. The metadata is written again at the hand-off (handoff).
func (e *eipWire) encode(p peer.ID, m wire.Message) (*pb.ObjectPieces, error) {
	switch m := m.(type) {
	case wire.Have:
		if m.Offer && !e.ids.Offerable(m.Group) {
			return nil, nil
		}
		v, ok := pieceBits(m.Bits)
		id, named := e.ids.ObjectID(m.Group)
		if !ok || !named {
			e.unwritten.Add(1)
			return nil, nil
		}
		if !e.ids.Live(m.Group) {
			return nil, nil
		}
		e.mu.Lock()
		pe := e.peer(p)
		told := pe.told[m.Group]
		have := told | v
		if have == told {
			e.mu.Unlock()
			return nil, nil // it adds nothing to what p was told
		}
		pe.told[m.Group] = have
		if !e.gone[m.Group] {
			e.ours[m.Group] |= have
		}
		e.mu.Unlock()
		return &pb.ObjectPieces{ObjectID: id, PiecesMetadata: Metadata{Have: have}.Bytes()}, nil
	case wire.Want:
		v, ok := pieceBits(m.Bits)
		id, named := e.ids.ObjectID(m.Group)
		if m.Standing || m.Probe || !ok || !named {
			e.unwritten.Add(1)
			return nil, nil
		}
		if !e.ids.Live(m.Group) {
			return nil, nil
		}
		e.mu.Lock()
		pe := e.peer(p)
		told := pe.told[m.Group]
		// EIP-8529: a node MUST NOT request a chunk from a peer it announced or sent that chunk to.
		request := v &^ (told | pe.sent[m.Group])
		e.mu.Unlock()
		if request == 0 {
			return nil, nil
		}
		return &pb.ObjectPieces{ObjectID: id, PiecesMetadata: Metadata{Have: told, Request: request}.Bytes()}, nil
	case wire.Chunk:
		id, named := e.ids.ObjectID(m.Group)
		if m.Index >= MaxPieces || !named {
			e.unwritten.Add(1)
			return nil, nil
		}
		if !e.ids.Live(m.Group) {
			return nil, nil
		}
		// Send-once per peer, EIP-8529's "MUST NOT send a peer a chunk it sent the peer before",
		// across relinks and reconnects until the group is no longer Live. It lives here, not in the
		// core's writer, because the binding hands each message to Waggle itself (sender.queue,
		// through handoff) and so knows which chunks it handed to go-waggle's Topic.SendMessage, which
		// reports nothing back. The writer's record is per link, and a per-peer one there would need
		// three fixes: its record outlives the link end it was
		// made on, which Unwritten then can't find; forgetGroup sweeps only live ends; and on an error
		// the driver drops the skipped positions without reporting them Unwritten, so a chunk never
		// handed to Waggle would stay recorded. The writer's per-link SendOnce
		// (seacast.WriterConfig), when it is set, still runs first, unchanged.
		//
		// The chunk is reserved before Attached.Write, under e.mu, since an old link's writer can
		// still be sending to p while the new link's has started. A chunk handed to Waggle stays
		// reserved whatever happens to its batch: p may have it, and nothing the binding reads can
		// show it doesn't. The new link's writer skips a chunk the old one's holds; if the old one's
		// hand-off then fails, the chunk is released but not written again by itself. p gets it from
		// another peer, or from the node at p's request once a have told p names it (an offer, a
		// later link's announcement); a chunk the node pushed need not be in any.
		bit := uint64(1) << m.Index
		e.mu.Lock()
		pe := e.peer(p)
		if pe.sent[m.Group]&bit != 0 {
			e.mu.Unlock()
			e.sentBefore.Add(1)
			return nil, nil
		}
		pe.sent[m.Group] |= bit
		e.mu.Unlock()
		att, pieces, ok := e.ids.Write(p, m)
		if !ok || len(pieces) == 0 || len(att) != 0 {
			e.release(p, m.Group, m.Index)
			if len(att) != 0 {
				return nil, fmt.Errorf("waggle: type %d wrote an attachment in EIP-8529's format", e.t)
			}
			return nil, nil
		}
		e.mu.Lock()
		if !e.gone[m.Group] {
			e.ours[m.Group] |= bit // the node holds what it writes
		}
		e.mu.Unlock()
		return &pb.ObjectPieces{ObjectID: id, Pieces: pieces}, nil
	default: // JOIN, GRAFT, PRUNE
		e.unwritten.Add(1)
		return nil, nil
	}
}

// decoded is the node's report that it decoded g, of n chunks: it holds them all.
func (e *eipWire) decoded(g seacast.GroupID, n int) {
	all := ^uint64(0)
	if n < MaxPieces {
		all = uint64(1)<<n - 1
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.gone[g] {
		e.ours[g] |= all
	}
}

// expired is the core's report that g expired: the node no longer holds its chunks, and ours takes
// none of g's again.
func (e *eipWire) expired(g seacast.GroupID) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.ours, g)
	e.gone[g] = true
}

// release takes chunk i of g out of what was sent to p: its ObjectPieces never reached Waggle. A
// chunk handed to Waggle stays.
func (e *eipWire) release(p peer.ID, g seacast.GroupID, i uint32) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if pe := e.peers[p]; pe != nil {
		pe.sent[g] &^= uint64(1) << i &^ pe.handed[g]
	}
}

// forget takes chunk i of g out of what p sent: the node read it but never had it, since the binding
// dropped it before the driver (a link not up yet, with its peer's early frames full). p sending it
// again is then no fault, and nor is p requesting it, though p holds it.
func (e *eipWire) forget(p peer.ID, g seacast.GroupID, i uint32) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if pe := e.peers[p]; pe != nil {
		pe.got[g] &^= uint64(1) << i
		pe.gotConn[g] &^= uint64(1) << i
	}
}

// groupOf is the group m is about.
func groupOf(m wire.Message) seacast.GroupID {
	switch m := m.(type) {
	case wire.Have:
		return m.Group
	case wire.Want:
		return m.Group
	case wire.Chunk:
		return m.Group
	}
	return ""
}

// handoff hands op, m's form to p, to Waggle with send, unless m's group is no longer Live, since a
// message can wait in its sender's queue past the group's deadline; it reports whether send ran. It
// runs under e.hand, so the hand-offs to p are in the order Waggle takes them, and it writes into
// op's metadata what p was told by then: the have is the union told p at the hand-off, and the
// request leaves out what was told or sent p since its encode. So a have encoded on an old link's
// sender and handed after a larger one of the new link's never reaches p smaller, nor a request of a
// chunk announced meanwhile. A chunk handed is recorded as handed: its reservation is never released.
func (e *eipWire) handoff(p peer.ID, m wire.Message, op *pb.ObjectPieces, send func()) bool {
	e.hand.Lock()
	defer e.hand.Unlock()
	g := groupOf(m)
	if !e.ids.Live(g) {
		return false
	}
	e.mu.Lock()
	pe := e.peer(p)
	if c, ok := m.(wire.Chunk); ok {
		pe.handed[g] |= uint64(1) << c.Index
	} else if meta, err := ParseMetadata(op.GetPiecesMetadata()); err == nil {
		told := pe.told[g] | meta.Have
		pe.told[g] = told
		op.PiecesMetadata = Metadata{Have: told, Request: meta.Request &^ (told | pe.sent[g])}.Bytes()
	}
	e.mu.Unlock()
	send()
	return true
}

// announced is one message of a new link's announcement, with the group it is about.
type announced struct {
	g  seacast.GroupID
	op *pb.ObjectPieces
}

// announcement is what a new link to p carries first: for every Live group in ours, what it told p and ours together. EIP-8529 says a node MUST send its have to
// each peer whenever it changed since it last told the peer, and a peer that connects after the
// node completed a group, or that forgot us, would otherwise not hear of it: the core announces
// nothing to a new link. ours misses the chunks the node holds but neither wrote nor decoded, such as
// those of a group it hasn't completed and came to hold while it had no other peer. Announcing what
// the node holds at each new link is the core's to do.
func (e *eipWire) announcement(p peer.ID) []announced {
	e.mu.Lock()
	groups := make([]seacast.GroupID, 0, len(e.ours))
	for g, v := range e.ours {
		if v != 0 {
			groups = append(groups, g)
		}
	}
	e.mu.Unlock()
	type named struct {
		g  seacast.GroupID
		id []byte
	}
	var live []named
	for _, g := range groups {
		if id, ok := e.ids.ObjectID(g); ok && e.ids.Live(g) {
			live = append(live, named{g, id})
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	pe := e.peer(p)
	var ops []announced
	for _, n := range live {
		have := pe.told[n.g] | e.ours[n.g]
		if have == 0 {
			continue
		}
		pe.told[n.g] = have
		ops = append(ops, announced{n.g, &pb.ObjectPieces{ObjectID: n.id, PiecesMetadata: Metadata{Have: have}.Bytes()}})
	}
	return ops
}

// decode is what an ObjectPieces p sent stands for, in the order gattaca-com/pq-silver gives them:
// the chunk, which stands whatever its metadata is, then the offer and the holding of its have,
// then the WANT of its request. An error drops the whole message; one that is wire.ErrViolation is a
// fault of p's.
func (e *eipWire) decode(p peer.ID, op *pb.ObjectPieces) ([]wire.Message, error) {
	id, md, pieces := op.GetObjectID(), op.GetPiecesMetadata(), op.GetPieces()
	// The whole message's shape first, recording nothing.
	if len(id) == 0 {
		return nil, fmt.Errorf("%w: waggle: a message with no objectID", wire.ErrViolation)
	}
	var meta Metadata
	if len(md) != 0 {
		var err error
		if meta, err = ParseMetadata(md); err != nil {
			return nil, err
		}
	}
	if err := e.ids.Parse(id, pieces); err != nil {
		return nil, err
	}
	g, err := e.ids.Group(p, id)
	if err != nil {
		return nil, err
	}
	if !g.Valid() || g.Type() != e.t {
		return nil, ErrMismatch
	}
	var chunk *seacast.Chunk
	var keep func()
	if len(pieces) != 0 {
		c, admit, k, err := e.ids.Take(p, g, pieces)
		switch {
		case err != nil:
			return nil, err
		case admit && c.Group != g:
			return nil, errOtherGroup
		case admit && c.Index >= MaxPieces:
			return nil, fmt.Errorf("%w: waggle: chunk %d of a ProofChunkMetadata's 64", wire.ErrViolation, c.Index)
		case admit:
			chunk, keep = &c, k
		}
		e.ids.Told(g, p) // a piece the type read: p holds the group's header
	}
	var bit uint64
	if chunk != nil {
		bit = uint64(1) << chunk.Index
	}
	e.mu.Lock()
	pe := e.peer(p)
	heard, got := pe.heard[g], pe.got[g]
	heardConn, gotConn := pe.heardConn[g], pe.gotConn[g]
	// EIP-8529's REJECTs, sukunrt's check among them (md.Request&(md.Have|pa.announced|pa.sentBy)).
	// A request of a chunk this message announces or carries is a violation. The others are with
	// rejects, on this connection or across; otherwise they are counted, each once, as on this
	// connection or only across (eipPeer says why).
	selfRequested := meta.Request&(meta.Have|bit) != 0
	repeated, shrunk, requested := bit&gotConn != 0, heardConn&^meta.Have != 0,
		meta.Request&(heardConn|gotConn) != 0
	repeatedAcross, shrunkAcross, requestedAcross := !repeated && bit&got != 0,
		!shrunk && heard&^meta.Have != 0, !requested && meta.Request&(heard|got) != 0
	if len(md) == 0 { // a message with no metadata leaves the have as it was
		shrunk, shrunkAcross = false, false
	}
	switch {
	case e.rejects && (repeated || repeatedAcross):
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: waggle: chunk %d of a group sent before", wire.ErrViolation, chunk.Index)
	case e.rejects && (shrunk || shrunkAcross):
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: waggle: a have without a chunk announced before", wire.ErrViolation)
	case selfRequested || e.rejects && (requested || requestedAcross):
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: waggle: a request of a chunk announced or sent", wire.ErrViolation)
	}
	pe.got[g] |= bit
	pe.gotConn[g] |= bit
	pe.heard[g] |= meta.Have
	pe.heardConn[g] |= meta.Have
	e.mu.Unlock()
	for _, f := range []struct {
		fault bool
		n     *atomic.Uint64
	}{{repeated, &e.repeated}, {repeatedAcross, &e.repeatedAcross}, {shrunk, &e.shrunk},
		{shrunkAcross, &e.shrunkAcross}, {requested, &e.requested}, {requestedAcross, &e.requestedAcross}} {
		if f.fault {
			f.n.Add(1)
		}
	}
	if repeated || repeatedAcross {
		chunk = nil // the peer sent it before: dropped, and the header it came with isn't kept
	} else if keep != nil {
		keep()
	}
	var msgs []wire.Message
	if chunk != nil {
		msgs = append(msgs, *chunk)
	}
	if meta.Have != 0 { // an offer and a holding, each with its own bits: the node may keep them
		msgs = append(msgs, wire.Have{Group: g, Bits: bitsOf(meta.Have), Offer: true},
			wire.Have{Group: g, Bits: bitsOf(meta.Have), Complete: meta.Have == ^uint64(0)})
		e.ids.Told(g, p) // p holds a chunk, so it holds the header
	}
	if meta.Request != 0 {
		msgs = append(msgs, wire.Want{Group: g, Bits: bitsOf(meta.Request)})
	}
	return msgs, nil
}
