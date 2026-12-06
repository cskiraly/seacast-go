package wire

// The messages (seacast.md §2): abstract, carried by the bindings on their wires. The node sends and
// handles JOIN, GRAFT, PRUNE, HAVE, WANT and CHUNK. EVIDENCE is defined because the spec fixes it,
// and no object type defines one in this version ([D6]). On the gossipsub binding the relation is
// the mesh and the payload's interest is the subscription (seacast.md §7's table).
//
// The enums are numbered as SEACAST's message encoding numbers them (seacast-bindings.md §1.2). The core reads
// them by name only; a binding whose wire numbers them otherwise maps them in its codec.

// PeerID is the binding's peer id, as the binding prints it.
type PeerID string

// Interest is what a node is to receive of a group (§1.2).
type Interest uint8

const (
	InterestAll      Interest = 0 // the whole object
	InterestDerived  Interest = 1 // computed by both ends from the node id and the custody count
	InterestDeclared Interest = 2 // told per group in a WANT: a sample
)

// Duty is what a node does for others (§1.2).
type Duty uint8

const (
	DutyNone    Duty = 0 // receives only; serves asks like any node
	DutyForward Duty = 1 // holds relations and forwards into others' interest
)

// Direction is a relation's direction (§4.1): OUT "I push you", IN "push me", or both.
type Direction uint8

const (
	DirectionOut  Direction = 0
	DirectionIn   Direction = 1
	DirectionBoth Direction = 2
)

// Colour is a relation's colour within its family (§1.3).
type Colour uint16

// NodeID is a node's id, which derived interest is computed from: an Ethereum node's ENR node id,
// or an id its binding derives where the application gives none.
type NodeID [32]byte

// Message is one of the seven messages below, as a value, and no other. A pointer to one satisfies
// the interface too, but is not a message: Encode refuses it, and the node's Frame skips it.
type Message interface{ isMessage() }

// Frame is one frame's messages, in order (§4's on_frame).
type Frame []Message

// Join is a node's declaration for one object type, per link, sent by both ends ([D11]). On the
// gossipsub binding JOIN is the subscription, and the rest comes from the application's table.
type Join struct {
	ObjectType TypeID
	// ForkDigest is the fork at which the sender runs the type: a link carries the type only where
	// both ends' JOINs name the same digest (seacast-bindings.md §1.2's JoinMsg). The gossipsub
	// binding carries it in the topic's name instead.
	ForkDigest   [4]byte
	Interest     Interest
	CustodyCount uint64 // the input to derived interest (the ENR's cgc), else 0
	Duty         Duty
	Colours      uint16 // M[T] as the sender runs it; a mismatch is no link for T
}

// Graft is relation maintenance per family and colour, and the yes to one (§4.1).
type Graft struct {
	ObjectType TypeID
	Family     FamilyID
	Colour     Colour
	Direction  Direction
	Answer     bool // the yes to the receiver's GRAFT
}

// Prune is the no to a GRAFT, or the end of a relation, at both ends (§4.1).
type Prune struct {
	ObjectType TypeID
	Family     FamilyID
	Colour     Colour
	Direction  Direction // the sender's view, as a GRAFT's
}

// Have is what the sender holds, verified ([c7]): a holding, or with Offer an offer ("you may ask
// me for these", §1.5). ClaimAll ([c10], the decode claim) and Complete ("my interest in this group
// is satisfied") are a holding's only ([D3]).
type Have struct {
	Group                     GroupID
	Bits                      Bits
	Offer, ClaimAll, Complete bool
}

// Want is "send me these", to this peer only ([D2]). Standing: also when they arrive (§4.10,
// [D12]); Hops: the forwarding steps the request may still take; Probe: the probe of a claim,
// answered whatever the sender holds (§4.6, R5).
type Want struct {
	Group           GroupID
	Bits            Bits
	Standing, Probe bool
	Hops            uint8
}

// Chunk is one chunk of a group (ChunkMsg). Context is what the object type adds that §2's
// ChunkMsg leaves to it: for the payload, its slot and beacon block root, which the payload's
// encoding carries; the cells' encoding (columns and rows) carries none. Only the object type reads
// what it means. Ref is the binding's handle on the chunk as it
// arrived (the gossipsub binding's message, so that forwarding sends the same bytes under the same
// id), valid while its group lives; nil for a chunk the node rebuilt.
//
// A node given a chunk, in a frame or a publication, may keep it, in its own store or the host's
// ChunkStore, without copying its slices, and its binding may send it on from them: the caller
// doesn't change their bytes after handing the chunk over.
type Chunk struct {
	Group               GroupID
	Index               uint32
	Data, Proof, Header []byte
	Context             []byte
	Ref                 any
}

// Evidence is reserved ([D6]): no object type defines one in this version.
type Evidence struct {
	Group GroupID
	Body  []byte
}

func (Join) isMessage()     {}
func (Graft) isMessage()    {}
func (Prune) isMessage()    {}
func (Have) isMessage()     {}
func (Want) isMessage()     {}
func (Chunk) isMessage()    {}
func (Evidence) isMessage() {}
