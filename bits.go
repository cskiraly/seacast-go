package seacast

import "math/bits"

// MaxHaveBytes bounds a bitmap (seacast-bindings.md §1.2's MAX_HAVE_BYTES, seacast-lite.md §2's): 8 192 indices.
const MaxHaveBytes = 1024

// Bits is a bitmap over a group's indices (seacast-bindings.md §1.2's Bitmap): index i is bit i % 8 of byte
// i / 8, least significant bit first. On the wire trailing zero bytes are dropped (Trim).
type Bits []byte

// Has says whether index i is set.
func (b Bits) Has(i uint32) bool {
	n := int(i / 8)
	return n < len(b) && b[n]&(1<<(i%8)) != 0
}

// Set sets index i, growing b as needed. An index past MaxHaveBytes's bound is ignored rather than
// grown into.
func (b *Bits) Set(i uint32) {
	if i >= MaxHaveBytes*8 {
		return
	}
	n := int(i / 8)
	for len(*b) <= n {
		*b = append(*b, 0)
	}
	(*b)[n] |= 1 << (i % 8)
}

// Clear clears index i; an index past the stored bytes is already clear.
func (b *Bits) Clear(i uint32) {
	if n := int(i / 8); n < len(*b) {
		(*b)[n] &^= 1 << (i % 8)
	}
}

// Or folds an encoded bitmap into b and returns the indices that were clear before, in order.
func (b *Bits) Or(enc []byte) []uint32 { return b.orInto(enc, nil) }

// orInto is Or, the indices newly set appended to dst.
func (b *Bits) orInto(enc []byte, dst []uint32) []uint32 {
	if len(*b) < len(enc) {
		*b = append(*b, make([]byte, len(enc)-len(*b))...)
	}
	for i, x := range enc {
		if flipped := x &^ (*b)[i]; flipped != 0 {
			for bit := uint32(0); bit < 8; bit++ {
				if flipped&(1<<bit) != 0 {
					dst = append(dst, uint32(i)*8+bit) // lint:ignore uintcast -- i < MaxHaveBytes.
				}
			}
		}
		(*b)[i] |= x
	}
	return dst
}

// AndNot is a copy of b with other's indices cleared; a nil other clears nothing.
func (b *Bits) AndNot(other *Bits) *Bits {
	out := append(Bits(nil), (*b)...)
	if other != nil {
		for i := range out {
			if i < len(*other) {
				out[i] &^= (*other)[i]
			}
		}
	}
	return &out
}

// Bytes is the wire form, b without its trailing zero bytes (Trim), as a byte slice.
func (b Bits) Bytes() []byte { return b.Trim() }

// Count is the number of indices set.
func (b Bits) Count() int {
	c := 0
	for _, x := range b {
		c += bits.OnesCount8(x)
	}
	return c
}

// Trim is b without its trailing zero bytes: the wire form.
func (b Bits) Trim() Bits {
	n := len(b)
	for n > 0 && b[n-1] == 0 {
		n--
	}
	return b[:n]
}

// Indices lists the indices set, in order.
func (b Bits) Indices() []uint32 { return b.appendIndices(nil) }

// appendIndices is Indices appended to out.
func (b Bits) appendIndices(out []uint32) []uint32 {
	for n, x := range b {
		for x != 0 {
			k := bits.TrailingZeros8(x)
			out = append(out, uint32(n)*8+uint32(k)) // lint:ignore uintcast -- a byte offset within MaxHaveBytes.
			x &^= 1 << k
		}
	}
	return out
}
