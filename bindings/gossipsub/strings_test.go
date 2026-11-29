package gossipsub

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/cskiraly/seacast-go/wire"
)

// The known answers below were built by hand from the byte layouts, not from this package's code:
// seacast-bindings.md §4 and seacast-lite.md §2 (the spec's main at ef0735a), and for the content id
// consensus-specs' Altair p2p-interface.md ("The message-id", master at 36888ee87b) with phase0's
// MESSAGE_DOMAIN_* values. A known answer is hex with its fields separated by spaces. The Altair ids
// were computed with `python3 -I` (hashlib) and checked again with sha256sum.
//
// Left out, because §4 leaves them open: a HaveBitmap whose bitmap ends in zero bytes on the wire
// (within the bound), a version 4 HaveBitmap in an IHAVE, and a version 1 WantIndex read by a node
// under seacast.md.

// keyHex is the group key used throughout: the bytes 0x00 to 0x1f, so that a misplaced or reversed
// key shows.
const keyHex = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"

// The strings' openings: "HAVE" (48415645) or "WANT" (57414e54), the version, the group.
const (
	haveV1 = "48415645 01 " + keyHex + " "
	haveV4 = "48415645 04 " + keyHex + " "
	wantV4 = "57414e54 04 " + keyHex + " "
)

var testKey = func() (k [32]byte) {
	for i := range k {
		k[i] = byte(i)
	}
	return k
}()

// unhex is a known answer's bytes.
func unhex(t *testing.T, s string) string {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatalf("known answer %q: %v", s, err)
	}
	return string(b)
}

func zeros(n int) string { return strings.Repeat("00", n) }

// bitsWith is n zero bytes but for byte at, which is x.
func bitsWith(n, at int, x byte) wire.Bits {
	b := make(wire.Bits, n)
	b[at] = x
	return b
}

func sameHave(a, b HaveBitmap) bool {
	return a.Version == b.Version && a.Key == b.Key && a.ClaimAll == b.ClaimAll &&
		a.Complete == b.Complete && bytes.Equal(a.Bits, b.Bits)
}

// haveKnown holds both ways. seacast-lite.md §2: HaveBitmap is MAGIC "HAVE", "then VERSION as a
// uint8", group: Bytes32, bits ("bit i = chunk index i; trailing zero bytes dropped"); index i is bit
// i % 8 of byte i // 8, least significant bit first (seacast-bindings.md §1.2's Bitmap, which §4
// names). Version 4, §4: "HAVE" ‖ 0x04 ‖ the group (32) ‖ flags (1: bit 0 claim_all, bit 1
// complete) ‖ the bitmap.
var haveKnown = []struct {
	name string
	h    HaveBitmap
	wire string
}{
	{"v1 indices 0 and 2", HaveBitmap{Version: 1, Key: testKey, Bits: wire.Bits{0x05}}, haveV1 + "05"},
	{"v1 index 9", HaveBitmap{Version: 1, Key: testKey, Bits: wire.Bits{0x00, 0x02}}, haveV1 + "00 02"},
	{"v1 indices 7 and 8", HaveBitmap{Version: 1, Key: testKey, Bits: wire.Bits{0x80, 0x01}}, haveV1 + "80 01"},
	// is_have_bitmap: "long enough to hold the group after them": 37 bytes are a bitmap, empty.
	{"v1 empty bitmap", HaveBitmap{Version: 1, Key: testKey}, haveV1},
	// "at most MAX_HAVE_BYTES" (§4), 1 024: index 8 191 is bit 7 of byte 1 023.
	{"v1 index 8191, at MAX_HAVE_BYTES", HaveBitmap{Version: 1, Key: testKey, Bits: bitsWith(1024, 1023, 0x80)},
		haveV1 + zeros(1023) + " 80"},
	{"v4 no flags", HaveBitmap{Version: 4, Key: testKey, Bits: wire.Bits{0x05}}, haveV4 + "00 05"},
	{"v4 claim_all", HaveBitmap{Version: 4, Key: testKey, ClaimAll: true, Bits: wire.Bits{0x05}}, haveV4 + "01 05"},
	{"v4 complete", HaveBitmap{Version: 4, Key: testKey, Complete: true, Bits: wire.Bits{0x05}}, haveV4 + "02 05"},
	{"v4 claim_all and complete", HaveBitmap{Version: 4, Key: testKey, ClaimAll: true, Complete: true,
		Bits: wire.Bits{0x05}}, haveV4 + "03 05"},
	// §4: a holding "holds after them a group and, at version 4, the claims' flags byte": 38 bytes.
	{"v4 empty bitmap, both flags", HaveBitmap{Version: 4, Key: testKey, ClaimAll: true, Complete: true},
		haveV4 + "03"},
	{"v4 index 8191, at MAX_HAVE_BYTES", HaveBitmap{Version: 4, Key: testKey, Bits: bitsWith(1024, 1023, 0x80)},
		haveV4 + "00 " + zeros(1023) + " 80"},
}

// haveEncodeOnly: the writer drops the trailing zero bytes ("trailing zero bytes dropped", §4 and
// seacast-lite.md §2), so these are known answers one way.
var haveEncodeOnly = []struct {
	name string
	h    HaveBitmap
	wire string
}{
	{"v1 trailing zero bytes dropped", HaveBitmap{Version: 1, Key: testKey, Bits: wire.Bits{0x05, 0x00, 0x00}},
		haveV1 + "05"},
	{"v1 all-zero bitmap written empty", HaveBitmap{Version: 1, Key: testKey, Bits: wire.Bits{0x00, 0x00}}, haveV1},
	{"v4 trailing zero bytes dropped", HaveBitmap{Version: 4, Key: testKey, ClaimAll: true,
		Bits: wire.Bits{0x00, 0x02, 0x00}}, haveV4 + "01 00 02"},
	// 1 025 bytes, the last zero: within MAX_HAVE_BYTES once its trailing zero byte is dropped.
	{"v1 1025 bytes, fits once trimmed", HaveBitmap{Version: 1, Key: testKey, Bits: bitsWith(1025, 1023, 0x80)},
		haveV1 + zeros(1023) + " 80"},
}

func TestHaveBitmapEncode(t *testing.T) {
	for _, c := range append(haveKnown[:len(haveKnown):len(haveKnown)], haveEncodeOnly...) {
		t.Run(c.name, func(t *testing.T) {
			got, err := c.h.Encode()
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if want := unhex(t, c.wire); got != want {
				t.Fatalf("Encode = %x, want %x", got, want)
			}
		})
	}
}

func TestParseHaveBitmap(t *testing.T) {
	for _, c := range haveKnown {
		t.Run(c.name, func(t *testing.T) {
			got, err := ParseHaveBitmap(unhex(t, c.wire))
			if err != nil {
				t.Fatalf("ParseHaveBitmap: %v", err)
			}
			if !sameHave(got, c.h) {
				t.Fatalf("ParseHaveBitmap = %+v, want %+v", got, c.h)
			}
		})
	}
}

// TestHaveBitmapEncodeErrors: what the writer refuses.
func TestHaveBitmapEncodeErrors(t *testing.T) {
	cases := []struct {
		name string
		h    HaveBitmap
		want error // nil: any error
	}{
		// "The versions this binding writes are version 1 ... and version 4" (§4).
		{"version 0", HaveBitmap{Version: 0, Key: testKey, Bits: wire.Bits{0x05}}, nil},
		{"version 2", HaveBitmap{Version: 2, Key: testKey, Bits: wire.Bits{0x05}}, nil},
		{"version 5", HaveBitmap{Version: 5, Key: testKey, Bits: wire.Bits{0x05}}, nil},
		// "An offer keeps version 1, which has no flags" (§4): a flag cannot be written at version 1.
		// Refusing it, rather than dropping it, is this API's choice.
		{"v1 with claim_all", HaveBitmap{Version: 1, Key: testKey, ClaimAll: true, Bits: wire.Bits{0x05}}, nil},
		{"v1 with complete", HaveBitmap{Version: 1, Key: testKey, Complete: true, Bits: wire.Bits{0x05}}, nil},
		// "at most MAX_HAVE_BYTES" (§4): index 8 192 needs a 1 025th byte.
		{"v1 index 8192, over MAX_HAVE_BYTES", HaveBitmap{Version: 1, Key: testKey, Bits: bitsWith(1025, 1024, 0x01)},
			ErrBitmapTooLong},
		{"v4 index 8192, over MAX_HAVE_BYTES", HaveBitmap{Version: 4, Key: testKey, Bits: bitsWith(1025, 1024, 0x01)},
			ErrBitmapTooLong},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := c.h.Encode()
			if err == nil {
				t.Fatalf("Encode = %x, want an error", s)
			}
			if c.want != nil && !errors.Is(err, c.want) {
				t.Fatalf("Encode: %v, want %v", err, c.want)
			}
		})
	}
}

// TestParseHaveBitmapMalformed: entries that are not a HaveBitmap, and a HaveBitmap that is a
// violation.
func TestParseHaveBitmapMalformed(t *testing.T) {
	cases := []struct {
		name string
		wire string
		want error
	}{
		// §4: "An entry is a holding ... if it opens with HaveBitmap's MAGIC and a version this binding
		// writes, and holds after them a group and, at version 4, the claims' flags byte with no
		// reserved bit set. ... Any other entry, one cut short included, is an opaque id".
		// Cut short:
		{"empty", "", ErrNotHaveBitmap},
		{"magic only", "48415645", ErrNotHaveBitmap},
		{"magic and version, no group", "48415645 01", ErrNotHaveBitmap},
		{"v1 group cut short by a byte", "48415645 01 " + keyHex[:62], ErrNotHaveBitmap},
		{"v4 group, no flags byte", haveV4, ErrNotHaveBitmap},
		// seacast-lite.md §4.1, which §4 reads IDONTWANTs by: "A stock id of 20 bytes ... is too short
		// to be a bitmap, whatever it opens with".
		{"20-byte stock id opening with HAVE 01", "48415645 01 " + keyHex[:30], ErrNotHaveBitmap},
		// Not MAGIC:
		{"magic HAVF", "48415646 01 " + keyHex + " 05", ErrNotHaveBitmap},
		{"magic have, lower case", "68617665 01 " + keyHex + " 05", ErrNotHaveBitmap},
		{"a WantIndex", wantV4 + "05000000 00 00", ErrNotHaveBitmap},
		// Not a version this binding writes ("The versions this binding writes are version 1 of
		// seacast-lite.md §2 ... and version 4"):
		{"version 0", "48415645 00 " + keyHex + " 05", ErrNotHaveBitmap},
		{"version 2", "48415645 02 " + keyHex + " 05", ErrNotHaveBitmap},
		{"version 3", "48415645 03 " + keyHex + " 05", ErrNotHaveBitmap},
		{"version 5", "48415645 05 " + keyHex + " 05", ErrNotHaveBitmap},
		{"version ff", "48415645 ff " + keyHex + " 05", ErrNotHaveBitmap},
		// A reserved bit: "the claims' flags byte with no reserved bit set", and "An entry with a
		// reserved bit set ... is ignored without penalty. For an IDONTWANT entry, ignored means not
		// read as a holding: the entry stays an opaque id".
		{"v4 reserved bit 2", haveV4 + "04 05", ErrNotHaveBitmap},
		{"v4 reserved bit 7", haveV4 + "80 05", ErrNotHaveBitmap},
		{"v4 both flags and reserved bit 2", haveV4 + "07 05", ErrNotHaveBitmap},
		// Not a holding, so on_holding's length check never runs on it: an opaque id, no penalty.
		{"v4 reserved bit 2, bitmap over MAX_HAVE_BYTES", haveV4 + "04 " + zeros(1024) + " 01", ErrNotHaveBitmap},
		// Over the bound: §4 "at most MAX_HAVE_BYTES"; IDONTWANT entries "are read as seacast-lite.md
		// §4.1 reads them", where "a longer id that opens with HaveBitmap's MAGIC and VERSION is taken
		// for one, and §8.2's checks apply to it": "the HAVE, or the IHAVE's bitmap, is ignored and
		// counts against the sender". At version 4 the entry is a holding (§4), and seacast.md's
		// on_holding penalises a length that fails valid_have.
		{"v1 index 8192, over MAX_HAVE_BYTES", haveV1 + zeros(1024) + " 01", ErrBitmapTooLong},
		{"v4 index 8192, over MAX_HAVE_BYTES", haveV4 + "00 " + zeros(1024) + " 01", ErrBitmapTooLong},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := ParseHaveBitmap(unhex(t, c.wire))
			if !errors.Is(err, c.want) {
				t.Fatalf("ParseHaveBitmap = %+v, %v; want %v", got, err, c.want)
			}
		})
	}
}

// wantKnown holds both ways. §4: "WANT" ‖ 0x04 ‖ the group (32) ‖ the index (4) ‖ flags (1: bit 0
// standing, bit 1 probe) ‖ hops (1): 43 bytes. "The index is a little-endian uint32".
var wantKnown = []struct {
	name string
	w    WantIndex
	wire string
}{
	{"index 5", WantIndex{Key: testKey, Index: 5}, wantV4 + "05000000 00 00"},
	{"standing", WantIndex{Key: testKey, Index: 5, Standing: true}, wantV4 + "05000000 01 00"},
	{"probe", WantIndex{Key: testKey, Index: 5, Probe: true}, wantV4 + "05000000 02 00"},
	{"standing and probe", WantIndex{Key: testKey, Index: 5, Standing: true, Probe: true}, wantV4 + "05000000 03 00"},
	{"standing, hops 1", WantIndex{Key: testKey, Index: 5, Standing: true, Hops: 1}, wantV4 + "05000000 01 01"},
	{"hops 2", WantIndex{Key: testKey, Index: 5, Hops: 2}, wantV4 + "05000000 00 02"},
	{"index 0x01020304, byte order", WantIndex{Key: testKey, Index: 0x01020304}, wantV4 + "04030201 00 00"},
	{"index 8191", WantIndex{Key: testKey, Index: 8191}, wantV4 + "ff1f0000 00 00"},
}

func TestWantIndexEncode(t *testing.T) {
	for _, c := range wantKnown {
		t.Run(c.name, func(t *testing.T) {
			got := c.w.Encode()
			if want := unhex(t, c.wire); got != want {
				t.Fatalf("Encode = %x, want %x", got, want)
			}
			if len(got) != WantIndexLen {
				t.Fatalf("Encode: %d bytes, want %d", len(got), WantIndexLen)
			}
		})
	}
}

func TestParseWantIndex(t *testing.T) {
	for _, c := range wantKnown {
		t.Run(c.name, func(t *testing.T) {
			got, ok := ParseWantIndex(unhex(t, c.wire), 2)
			if !ok || got != c.w {
				t.Fatalf("ParseWantIndex = %+v, %v; want %+v, true", got, ok, c.w)
			}
		})
	}
}

// TestParseWantIndexHops: §4, "a WANT whose hops is over its type's ROUTE_HOPS (seacast.md §6.3) is
// ignored without penalty"; at ROUTE_HOPS it is read.
func TestParseWantIndexHops(t *testing.T) {
	cases := []struct {
		hops, routeHops uint8
		ok              bool
	}{
		{0, 1, true},
		{1, 1, true},
		{2, 1, false},
		{2, 2, true},
		{3, 2, false},
		{255, 1, false},
	}
	for _, c := range cases {
		s := unhex(t, wantV4+"05000000 01 "+hex.EncodeToString([]byte{c.hops}))
		got, ok := ParseWantIndex(s, c.routeHops)
		if ok != c.ok {
			t.Errorf("hops %d, ROUTE_HOPS %d: ParseWantIndex = %+v, %v; want ok %v", c.hops, c.routeHops, got, ok, c.ok)
		}
		if ok && (got.Hops != c.hops || !got.Standing || got.Index != 5 || got.Key != testKey) {
			t.Errorf("hops %d, ROUTE_HOPS %d: ParseWantIndex = %+v", c.hops, c.routeHops, got)
		}
	}
}

// TestParseWantIndexMalformed: entries not read as a version 4 WantIndex.
func TestParseWantIndexMalformed(t *testing.T) {
	cases := []struct {
		name string
		wire string
	}{
		// §4: "a WANT of the wrong length ... is ignored without penalty", the length being "43 bytes".
		{"empty", ""},
		{"magic only", "57414e54"},
		{"magic and version only", "57414e54 04"},
		{"42 bytes: no hops", wantV4 + "05000000 00"},
		{"41 bytes: a version 1 WantIndex's length under version 4", wantV4 + "05000000"},
		{"44 bytes: a byte too many", wantV4 + "05000000 00 00 00"},
		// §4: "An entry with a reserved bit set ... is ignored without penalty."
		{"reserved bit 2", wantV4 + "05000000 04 00"},
		{"reserved bit 7", wantV4 + "05000000 80 00"},
		{"standing, probe and reserved bit 2", wantV4 + "05000000 07 00"},
		// Not "WANT" ‖ 0x04 (§4 gives a WANT's bytes at version 4 only): 43 bytes that are not one.
		// Which other versions a node reads, and what it does with them, is open in §4 for version 1;
		// version 5 has no layout at all.
		{"magic HAVE, 43 bytes", "48415645 04 " + keyHex + " 05000000 00 00"},
		{"magic WANU, 43 bytes", "57414e55 04 " + keyHex + " 05000000 00 00"},
		{"version 5, 43 bytes", "57414e54 05 " + keyHex + " 05000000 00 00"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got, ok := ParseWantIndex(unhex(t, c.wire), 1); ok {
				t.Fatalf("ParseWantIndex = %+v, true; want false", got)
			}
		})
	}
}

// The content id (seacast-lite.md §2): "the 20-byte message id of the Altair networking rules,
// computed over the topic and the decompressed chunk"; a message that does not decompress "gets the
// inherited Altair id, with no prefix". Altair: SHA256(MESSAGE_DOMAIN_VALID_SNAPPY +
// uint_to_bytes(Uint64(len(message.topic))) + message.topic + snappy_decompress(message.data))[:20],
// otherwise MESSAGE_DOMAIN_INVALID_SNAPPY and the raw data; the domains are 0x01000000 and
// 0x00000000. The topic is arbitrary here: its name "is left to the byte-exact phase"
// (seacast-lite.md §2).
const (
	testTopic   = "/seacast/test"                            // 13 bytes: 0d00000000000000
	testBody    = "seacast chunk"                            // the decompressed chunk, or the raw data
	testContent = "78a11b432b359f36e3fa0db1225329613b7a105d" // valid: 01000000 0d00000000000000 topic body
)

func TestAltairID(t *testing.T) {
	cases := []struct {
		topic, data  string
		decompressed bool
		want         string
	}{
		{testTopic, testBody, true, testContent},
		{testTopic, testBody, false, "f18acaf9da16fa75f0cf4504213e9431b70f5203"},
		{"", "", true, "ca888f40c3caca805b37a5434c75de5550616e07"},
	}
	for _, c := range cases {
		got := AltairID(c.topic, []byte(c.data), c.decompressed)
		if want := unhex(t, c.want); string(got[:]) != want {
			t.Errorf("AltairID(%q, %q, %v) = %x, want %x", c.topic, c.data, c.decompressed, got, want)
		}
	}
}

func content(t *testing.T) (c [20]byte) {
	copy(c[:], unhex(t, testContent))
	return c
}

// TestMessageID holds both ways. seacast-lite.md §2: message_id(f) = f.group + uint32_le(f.index) +
// content_id(f), "32 + 4 + 20 bytes".
func TestMessageID(t *testing.T) {
	cases := []struct {
		name string
		m    MessageID
		wire string
	}{
		{"index 5", MessageID{Key: testKey, Index: 5, Content: content(t)}, keyHex + " 05000000 " + testContent},
		{"index 0x01020304, byte order", MessageID{Key: testKey, Index: 0x01020304, Content: content(t)},
			keyHex + " 04030201 " + testContent},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			want := unhex(t, c.wire)
			if got := c.m.Encode(); got != want {
				t.Fatalf("Encode = %x, want %x", got, want)
			}
			if got, ok := ParseMessageID(want); !ok || got != c.m {
				t.Fatalf("ParseMessageID = %+v, %v; want %+v, true", got, ok, c.m)
			}
		})
	}
}

// TestParseMessageIDLength: seacast-lite.md §4.4's valid_id, "if len(a) != 56: return False".
func TestParseMessageIDLength(t *testing.T) {
	id := unhex(t, keyHex+" 05000000 "+testContent)
	for _, s := range []string{"", id[:55], id + "\x00", id[:20], unhex(t, wantV4+"05000000 00 00")} {
		if got, ok := ParseMessageID(s); ok {
			t.Errorf("ParseMessageID(%x) = %+v, true; want false", s, got)
		}
	}
}
