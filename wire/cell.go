package wire

import (
	"encoding/binary"
	"errors"
)

// A cell's chunk (0x07), the part of the encoding that only sampling uses: a column's or a row's
// cell, its header's shape (§1.6), and the cell that names a row's copy in its id.

// A cell chunk's sizes (§1.2, §1.4).
const (
	BytesPerCell = 2048
	KZGProofLen  = 48
	// HeaderFixedLen is the fixed part of a cell's PartialDataColumnHeader: the commitments'
	// offset, the SignedBeaconBlockHeader (208) and the inclusion proof (4 × 32). Each commitment
	// adds KZGCommitmentLen.
	HeaderFixedLen     = 4 + 208 + 4*32
	KZGCommitmentLen   = 48
	MaxBlobCommitments = 4096 // MAX_BLOB_COMMITMENTS_PER_BLOCK

	cellFixed    = GroupIDLen + 4 + BytesPerCell + KZGProofLen + 4
	maxHeaderLen = HeaderFixedLen + MaxBlobCommitments*KZGCommitmentLen
	maxCellBody  = cellFixed + 4 + maxHeaderLen
)

// cellSSZ is a cell chunk's SSZ, uncompressed: CellChunk, that is the group, the index, the cell
// (Data), the KZG proof (Proof), and the header list: empty, or Header, one
// PartialDataColumnHeader's SSZ.
func cellSSZ(c Chunk) ([]byte, error) {
	switch {
	case len(c.Data) != BytesPerCell || len(c.Proof) != KZGProofLen:
		return nil, errors.New("seacast: a cell is 2 048 bytes and its proof 48")
	case len(c.Header) > 0 && !validHeader(c.Header):
		return nil, errors.New("seacast: a cell's header is not a PartialDataColumnHeader")
	}
	b := make([]byte, 0, cellFixed+4+len(c.Header))
	b = binary.LittleEndian.AppendUint32(append(b, c.Group...), c.Index)
	b = append(append(b, c.Data...), c.Proof...)
	b = binary.LittleEndian.AppendUint32(b, cellFixed)
	if len(c.Header) > 0 {
		b = append(binary.LittleEndian.AppendUint32(b, 4), c.Header...)
	}
	return b, nil
}

// validHeader says whether h has a PartialDataColumnHeader's shape: the fixed part, with the
// commitments' offset at its end, then whole commitments, at most MaxBlobCommitments. Its
// contents are the object type's to check.
func validHeader(h []byte) bool {
	if len(h) < HeaderFixedLen || binary.LittleEndian.Uint32(h) != HeaderFixedLen {
		return false
	}
	n := len(h) - HeaderFixedLen
	return n%KZGCommitmentLen == 0 && n/KZGCommitmentLen <= MaxBlobCommitments
}

// cellChunkOf is the cell chunk whose SSZ is b. Its group names a column or a row, the types with
// cells.
func cellChunkOf(b []byte) (Message, error) {
	if len(b) < cellFixed || binary.LittleEndian.Uint32(b[cellFixed-4:]) != cellFixed {
		return nil, violation("a cell's chunk: its fixed part")
	}
	if t := TypeID(b[0]); t != TypeColumn && t != TypeRow {
		return nil, violation("a cell's chunk naming type %d", t)
	}
	c := Chunk{
		Group: GroupID(b[:GroupIDLen]),
		Index: binary.LittleEndian.Uint32(b[GroupIDLen:]),
		Data:  clone(b[GroupIDLen+4 : GroupIDLen+4+BytesPerCell]),
		Proof: clone(b[GroupIDLen+4+BytesPerCell : cellFixed-4]),
	}
	if h := b[cellFixed:]; len(h) > 0 { // a list of one: its element's offset, then the element
		if len(h) < 4 || binary.LittleEndian.Uint32(h) != 4 || !validHeader(h[4:]) {
			return nil, violation("a cell's header list")
		}
		c.Header = clone(h[4:])
	}
	return c, nil
}

// IDCell is the cell that names index i of g in its chunk's id (ChunkID): its own, but a row's cell
// is named in its column, whose GroupId is the cell's index in the row and whose index is the row's.
// A row's copy of a cell and its column's twin so share one id cell. ok is false for a row's index
// past a GroupId's.
func IDCell(g GroupID, i uint32) (GroupID, uint32, bool) {
	if g.Type() != TypeRow {
		return g, i, true
	}
	if i > 0xffff {
		return "", 0, false
	}
	return NewGroupID(TypeColumn, g.Key(), uint16(i)), uint32(g.Index()), true
}
