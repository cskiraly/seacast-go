package seacast

import (
	"bytes"
	"encoding/binary"

	"github.com/cskiraly/seacast-go/wire"
)

// The chunks and keys the node's tests share. Package wire's tests have their own copies.

func key(b byte) (k [32]byte) {
	for i := range k {
		k[i] = b
	}
	return k
}

func hexBytes(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

func le32(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }

func rep(b byte, n int) []byte { return bytes.Repeat([]byte{b}, n) }

// header is a cell group's header with n commitments.
func header(n int) []byte {
	return hexBytes(le32(340), rep(0xa0, 336), rep(0xb0, 48*n))
}

// cell is index of g, a cell, with header h.
func cell(g GroupID, index uint32, h []byte) Chunk {
	return Chunk{Group: g, Index: index, Data: rep(0x5a, wire.BytesPerCell), Proof: rep(0x6b, wire.KZGProofLen), Header: h}
}
