package seacast

import (
	"bytes"

	"github.com/cskiraly/seacast-go/wire"
)

// The chunks and keys the node's tests share. Package wire's tests have their own copies.

func key(b byte) (k [32]byte) {
	for i := range k {
		k[i] = b
	}
	return k
}

func rep(b byte, n int) []byte { return bytes.Repeat([]byte{b}, n) }

// cell is index of g, a cell, with header h.
func cell(g GroupID, index uint32, h []byte) Chunk {
	return Chunk{Group: g, Index: index, Data: rep(0x5a, wire.BytesPerCell), Proof: rep(0x6b, wire.KZGProofLen), Header: h}
}
