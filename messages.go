package seacast

import "github.com/cskiraly/seacast-go/wire"

// The protocol's messages and ids (seacast.md §2, §3) are defined in package wire, beside their
// byte encoding (seacast-bindings.md §1), so that a binding can read and write them without the
// node. The node's API names them here, as aliases: a Chunk is a wire.Chunk.

type (
	// Message is one of seacast.md §2's messages: Join, Graft, Prune, Have, Want, Chunk or Evidence.
	Message = wire.Message
	// Frame is one frame's messages, in order (§4's on_frame).
	Frame = wire.Frame

	// The messages of seacast.md §2, each documented in package wire.

	// Join is a JOIN: a node's declaration for one object type, per link (wire.Join).
	Join = wire.Join
	// Graft is a GRAFT: relation maintenance per family and colour, and the yes to one (wire.Graft).
	Graft = wire.Graft
	// Prune is a PRUNE: the no to a GRAFT, or the end of a relation (wire.Prune).
	Prune = wire.Prune
	// Have is a HAVE: what the sender holds, or with Offer an offer (wire.Have).
	Have = wire.Have
	// Want is a WANT: "send me these", to this peer only (wire.Want).
	Want = wire.Want
	// Chunk is a CHUNK: one chunk of a group (wire.Chunk). A node keeps a chunk's slices without
	// copying them, so the caller doesn't change them after handing the chunk over.
	Chunk = wire.Chunk
	// Evidence is reserved: no object type defines one in this version (wire.Evidence).
	Evidence = wire.Evidence

	// The protocol's ids and the types of the messages' fields, each documented in package wire.

	// GroupID names a group: its object type, its key and its index (wire.GroupID).
	GroupID = wire.GroupID
	// GroupIndex names one (group, index) pair by a binding's own name for the group; the node
	// doesn't use it (wire.GroupIndex).
	GroupIndex = wire.GroupIndex
	// TypeID names an object type: the payload 0, columns 1, rows 2 (wire.TypeID).
	TypeID = wire.TypeID
	// FamilyID is a group's relation key: the payload 0, a column's index, a row's subnet
	// (wire.FamilyID).
	FamilyID = wire.FamilyID
	// Bits is a bitmap over a group's indices (wire.Bits).
	Bits = wire.Bits
	// Interest is what a node is to receive of a group (wire.Interest).
	Interest = wire.Interest
	// Duty is what a node does for others (wire.Duty).
	Duty = wire.Duty
	// Direction is a relation's direction: out, in, or both (wire.Direction).
	Direction = wire.Direction
	// Colour is a relation's colour within its family (wire.Colour).
	Colour = wire.Colour
	// NodeID is the id derived interest is computed from, the ENR's node id (wire.NodeID).
	NodeID = wire.NodeID
	// PeerID is the binding's peer id, as the binding prints it (wire.PeerID).
	PeerID = wire.PeerID
)

const (
	// TypePayload, TypeColumn and TypeRow are the object types 0, 1 and 2: the payload, the
	// columns and the rows (wire.TypeID).
	TypePayload = wire.TypePayload
	TypeColumn  = wire.TypeColumn
	TypeRow     = wire.TypeRow

	// InterestAll, InterestDerived and InterestDeclared are a JOIN's interest kinds (wire.Interest).
	InterestAll      = wire.InterestAll
	InterestDerived  = wire.InterestDerived
	InterestDeclared = wire.InterestDeclared

	// DutyNone and DutyForward are a JOIN's duties (wire.Duty).
	DutyNone    = wire.DutyNone
	DutyForward = wire.DutyForward

	// DirectionOut, DirectionIn and DirectionBoth are a GRAFT's or a PRUNE's directions
	// (wire.Direction).
	DirectionOut  = wire.DirectionOut
	DirectionIn   = wire.DirectionIn
	DirectionBoth = wire.DirectionBoth

	// GroupIDLen is a GroupId's length in bytes: the type, the key and the index.
	GroupIDLen = wire.GroupIDLen
	// MaxHaveBytes is MAX_HAVE_BYTES, a bitmap's bound in bytes.
	MaxHaveBytes = wire.MaxHaveBytes
)

// NewGroupID is the GroupId of type t, key and index (wire.NewGroupID).
func NewGroupID(t TypeID, key [32]byte, index uint16) GroupID { return wire.NewGroupID(t, key, index) }
