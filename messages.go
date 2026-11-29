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

	Join     = wire.Join
	Graft    = wire.Graft
	Prune    = wire.Prune
	Have     = wire.Have
	Want     = wire.Want
	Chunk    = wire.Chunk
	Evidence = wire.Evidence

	GroupID    = wire.GroupID
	GroupIndex = wire.GroupIndex
	TypeID     = wire.TypeID
	FamilyID   = wire.FamilyID
	Bits       = wire.Bits
	Interest   = wire.Interest
	Duty       = wire.Duty
	Direction  = wire.Direction
	Colour     = wire.Colour
	NodeID     = wire.NodeID
	PeerID     = wire.PeerID
)

const (
	TypePayload = wire.TypePayload
	TypeColumn  = wire.TypeColumn
	TypeRow     = wire.TypeRow

	InterestAll      = wire.InterestAll
	InterestDerived  = wire.InterestDerived
	InterestDeclared = wire.InterestDeclared

	DutyNone    = wire.DutyNone
	DutyForward = wire.DutyForward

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
