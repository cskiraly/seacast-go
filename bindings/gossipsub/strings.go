package gossipsub

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"github.com/cskiraly/seacast-go/wire"
)

// The strings' magic, versions and lengths (seacast-bindings.md §4, seacast-lite.md §2).
const (
	HaveMagic = "HAVE"
	WantMagic = "WANT"

	// Version1 is seacast-lite.md §2's version of the strings: a HaveBitmap without flags. An offer
	// is written at it.
	Version1 = 1
	// Version4 carries the extra fields: a holding's flags byte after the group, and a WANT's flags
	// and hops after the index.
	Version4 = 4

	// WantIndexLen is a version 4 WantIndex's length: the magic 4, the version 1, the group 32, the
	// index 4, the flags 1 and hops 1.
	WantIndexLen = 43
	// MessageIDLen is a payload chunk's structured message id's length: the group's key 32, the
	// index 4 and the content id 20.
	MessageIDLen = 56
)

// The strings' parts: the opening every string has (the magic, the version, the group), and the
// flags' bits.
const (
	headLen = 4 + 1 + 32

	haveClaimAll = 1 << 0
	haveComplete = 1 << 1
	wantStanding = 1 << 0
	wantProbe    = 1 << 1
)

var (
	// ErrNotHaveBitmap says a string is not a HaveBitmap this binding reads: it does not open with
	// HaveMagic and a version this binding writes (1 or 4), it is cut short of the group (and at
	// version 4 of the flags byte), or its flags byte has a reserved bit set. In an IDONTWANT the
	// entry is an opaque id, kept with stock gossipsub's admission and lifetime; in an IHAVE it is
	// ignored without penalty (seacast-bindings.md §4).
	ErrNotHaveBitmap = errors.New("gossipsub: not a HaveBitmap")
	// ErrBitmapTooLong says a HaveBitmap's bitmap is longer than wire.MaxHaveBytes. Received, the
	// entry is ignored and counts against its sender (seacast-lite.md §8.2, seacast.md's on_holding).
	ErrBitmapTooLong = errors.New("gossipsub: a HaveBitmap's bitmap over MAX_HAVE_BYTES")
)

// HaveBitmap is a holding (in an IDONTWANT) or an offer (in an IHAVE) as one message-id string:
// HaveMagic, the version as a uint8, the group's key, at version 4 a flags byte (bit 0 ClaimAll, bit
// 1 Complete), then the bitmap, least significant bit first, its trailing zero bytes dropped.
type HaveBitmap struct {
	Version  uint8    // Version1 or Version4
	Key      [32]byte // the group's key (seacast-lite.md §2)
	ClaimAll bool     // version 4 only
	Complete bool     // version 4 only
	Bits     wire.Bits
}

// Encode is h's string. Bits is written without its trailing zero bytes. It fails for a version
// other than 1 or 4, for a flag set at version 1, which has no flags byte, and for a bitmap over
// wire.MaxHaveBytes once trimmed (ErrBitmapTooLong).
func (h HaveBitmap) Encode() (string, error) {
	bits := h.Bits.Trim()
	if len(bits) > wire.MaxHaveBytes {
		return "", ErrBitmapTooLong
	}
	var flags byte
	if h.ClaimAll {
		flags |= haveClaimAll
	}
	if h.Complete {
		flags |= haveComplete
	}
	n := headLen + len(bits)
	switch h.Version {
	case Version1:
		if flags != 0 {
			return "", errors.New("gossipsub: a version 1 HaveBitmap has no flags")
		}
	case Version4:
		n++
	default:
		return "", fmt.Errorf("gossipsub: no HaveBitmap version %d", h.Version)
	}
	var b strings.Builder
	b.Grow(n)
	b.WriteString(HaveMagic)
	b.WriteByte(h.Version)
	b.Write(h.Key[:])
	if h.Version == Version4 {
		b.WriteByte(flags)
	}
	b.Write(bits)
	return b.String(), nil
}

// ParseHaveBitmap reads an IHAVE's or an IDONTWANT's entry as a HaveBitmap. The error is
// ErrNotHaveBitmap for an entry that is not one and ErrBitmapTooLong for one whose bitmap is over
// the bound.
func ParseHaveBitmap(s string) (HaveBitmap, error) {
	if len(s) < headLen || s[:len(HaveMagic)] != HaveMagic {
		return HaveBitmap{}, ErrNotHaveBitmap
	}
	h := HaveBitmap{Version: s[4]}
	rest := s[headLen:]
	switch h.Version {
	case Version1:
	case Version4:
		if len(rest) == 0 || rest[0]&^(haveClaimAll|haveComplete) != 0 {
			return HaveBitmap{}, ErrNotHaveBitmap
		}
		h.ClaimAll = rest[0]&haveClaimAll != 0
		h.Complete = rest[0]&haveComplete != 0
		rest = rest[1:]
	default:
		return HaveBitmap{}, ErrNotHaveBitmap
	}
	// Only a holding or an offer is held to the bound (on_holding's valid_have), so this check comes
	// after the ones above.
	if len(rest) > wire.MaxHaveBytes {
		return HaveBitmap{}, ErrBitmapTooLong
	}
	copy(h.Key[:], s[5:headLen])
	if len(rest) > 0 {
		h.Bits = wire.Bits(rest)
	}
	return h, nil
}

// WantIndex is an ask by index (in an IWANT) as one message-id string, at version 4: WantMagic, the
// version, the group's key, the index as a little-endian uint32, a flags byte (bit 0 Standing, bit 1
// Probe) and Hops: WantIndexLen bytes.
type WantIndex struct {
	Key      [32]byte // the group's key (seacast-lite.md §2)
	Index    uint32
	Standing bool
	Probe    bool
	Hops     uint8
}

// Encode is w's string, at version 4.
func (w WantIndex) Encode() string {
	var b [WantIndexLen]byte
	copy(b[:], WantMagic)
	b[4] = Version4
	copy(b[5:headLen], w.Key[:])
	binary.LittleEndian.PutUint32(b[headLen:], w.Index)
	if w.Standing {
		b[headLen+4] |= wantStanding
	}
	if w.Probe {
		b[headLen+4] |= wantProbe
	}
	b[headLen+5] = w.Hops
	return string(b[:])
}

// ParseWantIndex reads an IWANT's entry as a version 4 WantIndex. ok is false for an entry that is
// not one, and for one that §4 has ignored without penalty: of the wrong length, with a reserved
// flag bit set, or whose Hops is over routeHops, the ROUTE_HOPS of the group's type.
func ParseWantIndex(s string, routeHops uint8) (w WantIndex, ok bool) {
	if len(s) != WantIndexLen || s[:len(WantMagic)] != WantMagic || s[4] != Version4 {
		return WantIndex{}, false
	}
	flags, hops := s[headLen+4], s[headLen+5]
	if flags&^(wantStanding|wantProbe) != 0 || hops > routeHops {
		return WantIndex{}, false
	}
	copy(w.Key[:], s[5:headLen])
	w.Index = le32(s[headLen:])
	w.Standing = flags&wantStanding != 0
	w.Probe = flags&wantProbe != 0
	w.Hops = hops
	return w, true
}

// MessageID is a payload chunk's structured message id (seacast-lite.md §2's message_id): the
// group's key, the chunk's index as a little-endian uint32, and the content id, MessageIDLen bytes.
type MessageID struct {
	Key     [32]byte
	Index   uint32
	Content [20]byte // AltairID over the topic and the decompressed chunk
}

// Encode is m's string.
func (m MessageID) Encode() string {
	var b [MessageIDLen]byte
	copy(b[:32], m.Key[:])
	binary.LittleEndian.PutUint32(b[32:], m.Index)
	copy(b[36:], m.Content[:])
	return string(b[:])
}

// ParseMessageID reads a string of MessageIDLen bytes as a structured id; ok is false for any other
// length. Whether its index is one its group can have is the caller's check.
func ParseMessageID(s string) (m MessageID, ok bool) {
	if len(s) != MessageIDLen {
		return MessageID{}, false
	}
	copy(m.Key[:], s[:32])
	m.Index = le32(s[32:])
	copy(m.Content[:], s[36:])
	return m, true
}

// AltairID is the 20-byte message id of the Altair networking rules: the first 20 bytes of SHA-256
// over a domain, the topic's length as a little-endian uint64, the topic and data. With decompressed,
// data is the message's snappy-decompressed data and the domain MESSAGE_DOMAIN_VALID_SNAPPY
// (0x01000000); without, data is the raw data of a message that does not decompress, and the domain
// MESSAGE_DOMAIN_INVALID_SNAPPY (0x00000000).
func AltairID(topic string, data []byte, decompressed bool) [20]byte {
	// The domain, the topic's length and the topic, in one buffer that stays on the stack for a topic
	// of up to 116 bytes (io.WriteString would move the digest to the heap).
	var buf [128]byte
	if decompressed {
		buf[0] = 0x01
	}
	binary.LittleEndian.PutUint64(buf[4:], uint64(len(topic)))
	d := sha256.New()
	d.Write(append(buf[:4+8], topic...))
	d.Write(data)
	var id [20]byte
	copy(id[:], d.Sum(buf[:0]))
	return id
}

// le32 reads a little-endian uint32 from the first 4 bytes of s.
func le32(s string) uint32 {
	return uint32(s[0]) | uint32(s[1])<<8 | uint32(s[2])<<16 | uint32(s[3])<<24
}
