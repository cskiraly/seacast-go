package driver

import (
	"slices"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/wire"
)

// appendMessages appends to dst the messages an entry's items carry, in order, and then its asks as
// one WANT per group and probe flag, in the order of each one's first ask (the writer hands out a
// fragment's asks as items, seacast.EntryItem). The host's own asks of stock messages (AskItem with
// Stock) have no message on these bindings and are left out.
func appendMessages(dst []wire.Message, items []seacast.EntryItem) []wire.Message {
	var wants []wire.Want
	for _, it := range items {
		a := it.Ask
		if a == nil {
			if it.Msg != nil {
				dst = append(dst, it.Msg)
			}
			continue
		}
		if a.Ask.Stock {
			continue
		}
		g, probe := a.Ask.Cell.Group, a.Ask.Flags.Probe
		k := slices.IndexFunc(wants, func(w wire.Want) bool { return w.Group == g && w.Probe == probe })
		if k < 0 {
			wants = append(wants, wire.Want{Group: g, Probe: probe})
			k = len(wants) - 1
		}
		wants[k].Bits.Set(a.Ask.Cell.Index)
	}
	for _, w := range wants {
		dst = append(dst, w)
	}
	return dst
}

// EstimateSize is an entry's bytes on the wire, for the room: each message's frame, a chunk's
// counted uncompressed, and its asks as one WANT per group. It is an estimate: a chunk's body is
// compressed when written.
func EstimateSize(_ seacast.End, e seacast.Entry) int {
	n := 0
	var groups []wire.GroupID
	for _, it := range e.Items {
		if a := it.Ask; a != nil {
			if !a.Ask.Stock && !slices.Contains(groups, a.Ask.Cell.Group) {
				groups = append(groups, a.Ask.Cell.Group)
			}
			continue
		}
		switch m := it.Msg.(type) {
		case nil:
		case wire.Chunk:
			n += chunkFrame + len(m.Data) + len(m.Proof) + len(m.Header) + len(m.Context)
		default:
			if f, err := wire.AppendFrame(nil, m); err == nil {
				n += len(f)
			}
		}
	}
	return n + len(groups)*wantFrame
}

// The fixed bytes of a chunk's frame and of a WANT's, near enough for the room: the length, the
// kind, the group, the index and the SSZ offsets; a WANT's bitmap is counted at a few bytes.
const (
	chunkFrame = 3 + 1 + wire.GroupIDLen + 4 + 3*4 + wire.DescriptorLen
	wantFrame  = 3 + 1 + wire.GroupIDLen + 1 + 1 + 4 + 8
)
