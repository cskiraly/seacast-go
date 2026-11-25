package seacast

import "encoding/binary"

// TypeID names an object type (seacast-bindings.md §1.2's TypeId): the payload 0, columns 1,
// rows 2; a new object type takes the next value.
type TypeID uint8

const (
	TypePayload TypeID = 0
	TypeColumn  TypeID = 1
	TypeRow     TypeID = 2
)

// FamilyID is a group's relation key (§1.2's FamilyId): the payload 0, a column's index, a row's
// subnet.
type FamilyID uint16

// GroupIDLen is a GroupID's length: the type, the key and the index.
const GroupIDLen = 1 + 32 + 2

// GroupID names a group (seacast-bindings.md §1.2's GroupId): its object type, its key (the payload's group
// key, seacast-lite.md §1; a column's or a row's block root) and its index (the payload 0; a column's
// index; a row's, the blob's). The string is the GroupId's SSZ, 35 bytes, so that every binding
// names a group the same way; the core compares it and never reads into it.
type GroupID string

// NewGroupID is the GroupID of (t, key, index).
func NewGroupID(t TypeID, key [32]byte, index uint16) GroupID {
	var b [GroupIDLen]byte
	b[0] = byte(t)
	copy(b[1:33], key[:])
	binary.LittleEndian.PutUint16(b[33:], index)
	return GroupID(b[:])
}

// Valid says whether g has a GroupId's length.
func (g GroupID) Valid() bool { return len(g) == GroupIDLen }

// Type is g's object type. g must be Valid.
func (g GroupID) Type() TypeID { return TypeID(g[0]) }

// Key is g's key. g must be Valid.
func (g GroupID) Key() (key [32]byte) {
	copy(key[:], g[1:33])
	return key
}

// Index is g's index within its type and key. g must be Valid.
func (g GroupID) Index() uint16 { return binary.LittleEndian.Uint16([]byte(g[33:])) }

// GroupIndex names one (group, index) pair (seacast.md §1.1's project and cross). Root is the
// binding's name for the group: the gossipsub binding's 32-byte root, until the core's callers
// name groups by GroupID.
type GroupIndex struct {
	Root  string
	Index uint32
}
