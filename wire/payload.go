package wire

import (
	"encoding/binary"
	"errors"
)

// The payload's chunk (0x06), the part of the encoding that only broadcast uses.

// The payload chunk's sizes (§1.2, §1.4).
const (
	// DescriptorLen is the payload's SegmentDescriptor, which its chunk carries under design A
	// (seacast-lite.md §1), the design this encoding implements.
	DescriptorLen = 51
	// PayloadContextLen is what the payload's chunk carries before its group: the slot (uint64) and
	// the beacon block root. The core passes it through as Chunk.Context.
	PayloadContextLen = 8 + 32
	MaxProofSteps     = 14        // the payload's proof: List[Bytes32, 14]
	MaxSegmentSize    = 32 * 1024 // the payload's data: ByteList[MAX_SEGMENT_SIZE]

	payloadFixed = PayloadContextLen + 32 + DescriptorLen + 4 + 4 + 4
)

// payloadSSZ is the payload chunk's SSZ, uncompressed: seacast-lite.md §2's Chunk under design A,
// that is Context (the slot and the beacon block root), the group's key, Header (the descriptor),
// the index, the proof (Proof, its steps of 32 bytes in order) and Data. Its group is
// GroupId(0, key, 0) (§1.2).
func payloadSSZ(c Chunk) ([]byte, error) {
	switch {
	case c.Group.Index() != 0:
		return nil, errors.New("seacast: the payload's group has index 0")
	case len(c.Context) != PayloadContextLen || len(c.Header) != DescriptorLen:
		return nil, errors.New("seacast: the payload's chunk needs its slot, block root and descriptor")
	case len(c.Proof)%32 != 0 || len(c.Proof) > MaxProofSteps*32 || len(c.Data) > MaxSegmentSize:
		return nil, errors.New("seacast: the payload's proof or data out of bounds")
	}
	key := c.Group.Key()
	b := make([]byte, 0, payloadFixed+len(c.Proof)+len(c.Data))
	b = append(append(append(b, c.Context...), key[:]...), c.Header...)
	b = binary.LittleEndian.AppendUint32(b, c.Index)
	b = binary.LittleEndian.AppendUint32(b, payloadFixed)
	b = binary.LittleEndian.AppendUint32(b, uint32(payloadFixed+len(c.Proof)))
	return append(append(b, c.Proof...), c.Data...), nil
}

func payloadChunkOf(b []byte) (Message, error) {
	if len(b) < payloadFixed {
		return nil, violation("the payload's chunk of %d bytes", len(b))
	}
	po := binary.LittleEndian.Uint32(b[payloadFixed-8:])
	do := binary.LittleEndian.Uint32(b[payloadFixed-4:])
	switch {
	case po != payloadFixed || do < po || uint64(do) > uint64(len(b)):
		return nil, violation("the payload's chunk: offsets %d, %d", po, do)
	case (do-po)%32 != 0 || (do-po)/32 > MaxProofSteps:
		return nil, violation("the payload's chunk: a proof of %d bytes", do-po)
	case len(b)-int(do) > MaxSegmentSize:
		return nil, violation("the payload's chunk: %d bytes of data", len(b)-int(do))
	}
	var key [32]byte
	copy(key[:], b[PayloadContextLen:])
	return Chunk{
		Group:   NewGroupID(TypePayload, key, 0),
		Index:   binary.LittleEndian.Uint32(b[PayloadContextLen+32+DescriptorLen:]),
		Context: clone(b[:PayloadContextLen]),
		Header:  clone(b[PayloadContextLen+32 : PayloadContextLen+32+DescriptorLen]),
		Proof:   clone(b[po:do]),
		Data:    clone(b[do:]),
	}, nil
}
