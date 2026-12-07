package seacast

import "errors"

// The selection strategies: each choice of chunks or peers that the protocol leaves to the node has
// a field of Config or WriterConfig whose type names its strategies. A type's zero value is the
// strategy the node ran before the choice had a name, so a config that doesn't set the field runs
// as before. NewNode and NewWriter refuse a value outside its type's set (Config.Validate,
// WriterConfig.Validate).

// AskOrder is the order of the chunks the node asks for (Config.AskOrder): of the indices of a
// group it asks for together, which go first. The lists it orders are an offer's candidates (after
// their draw, or the host's order in SelectOffers), a gate's ledger and StartDelay's, the IHAVE
// limits' held-back asks at the heartbeat, and the retries waiting for a free announcer
// (OneAskPerPeer) with the indices held back (AskCap, OneAskPerPeer). The retries of OfferTTL's
// sweep and the last resort's asks keep their own order whatever it is.
type AskOrder uint8

const (
	// AskAsListed, the zero value, asks each list in its own order:
	//   - an offer's candidates in the order drawn (on_offer's draw, or the host's in SelectOffers);
	//   - a gate's ledger, and StartDelay's, in index order;
	//   - the IHAVE limits' held-back asks in the order held;
	//   - a group's retries waiting for a free announcer in the order they waited, then its indices
	//     held back in the order held.
	AskAsListed AskOrder = iota
	// AskRarest: of the indices of a group the node asks for together, in each list AskOrder
	// names, those the fewest peers offered go first, and ties keep the order they had (EIP-8529's
	// Request: "SHOULD first request the chunks that the fewest of its peers announced"). A
	// group's waiting retries and held-back indices go as one list, with OneAskPerPeer also with
	// the retry whose ask's window ran (askrarest.go); without OneAskPerPeer that retry runs alone. A
	// chunk's count is the peers whose offer of it the node keeps (Offers.Count). A list the node
	// keeps stays in the order of its last sort, so later ties keep that order. StartDelay's ledger
	// is drawn in a random order before its sort (seacast-rs's shuffle), so its ties go in that
	// order.
	AskRarest
)

// RetryPeer is the choice of the announcer an ask goes to where the node picks it
// (Config.RetryPeer): the ask on an offer goes to the peer that offered, and a claim's probe to a
// claimant the node draws (Draws.OfferDraw), so neither is RetryPeer's. Its users are three:
// retry_offer (the retry, Window + RetrySlack after an ask, and the asks that go as the retry does:
// a gate's ledger, StartDelay's end, the IHAVE limits' and the ask cap's held-back asks);
// OneAskPerPeer's take-up of a group's waiting retries and held-back indices when an announcer
// comes free, which asks as retry_offer does; and the last resort's ask of a parked announcer
// (ask_parked). Each picks among the announcers it may ask: retry_offer among those neither parked
// nor tied, the last resort among the untied ones unparked meanwhile, or else the parked ones it
// has not asked yet; and both among those with no ask of the chunk outstanding (with OneAskPerPeer,
// and no ask of the group open).
type RetryPeer uint8

const (
	// RetryUntried, the zero value and the only one, is seacast-lite.md §6.1's untried, else
	// least_recently_tried: the first of the announcers, in their order, that the node has not
	// asked for the chunk yet, else the one it asked longest ago, the first of those asked at the
	// same instant. The announcers' order (announcers) is the chunk's ordered list, the peers in
	// the order their offers came, then the other peers that offered it in the node's own order:
	// by the Draws authority's AnnouncerRanker, larger first, then the larger peer, or by the peer
	// alone without one. So AnnouncerRanker bears on the pick only among the announcers beyond the
	// ordered list: which of them is the first untried, and which of those asked at the same
	// instant is picked.
	RetryUntried RetryPeer = iota
)

// PushOrder is choose_push's choice of peers (Config.PushOrder): the order in which a chunk's push
// candidates take the push budget's places, at the source and at a relay. choosePush returns the
// candidates in that order, and the first budget are its push targets; what becomes of each is the
// caller's (with SenderInForward, a relay's sender may take a place, and it is not pushed to). At a
// relay, forward returns the rest as the peers to offer the chunk to instead; the source's plan
// keeps only its targets, and its offers at publish (offerAtPublish) are not choose_push's.
type PushOrder uint8

const (
	// PushFewestHeld, the zero value and the only one, is choose_push (seacast-lite.md §5.3, card
	// 16's safer form): "the candidates are ranked: peers the guard demotes last, the others by the
	// chunks of the group they are known to hold, fewest first, and ties by the tie-break. A
	// forwarding node then draws its targets at random among the peers the guard does not demote
	// whose count is at or below their median, and fills any places left in rank order. The source
	// takes the ranking as it is." When the budget covers every candidate, they go as given. A
	// peer's count is the chunks of the group it told the node it holds and those the node chose
	// to push it. It is the P2P-streaming schedulers' MDp, the peer that holds the fewest of the
	// sender's chunks (IMSAA 2009, §II-B), counted within one group. §5.3's title calls it furthest
	// behind first, but within a group no peer is behind in time, only short of chunks.
	PushFewestHeld PushOrder = iota
)

// PushTieBreak is choose_push's tie-break (Config.PushTieBreak, PushChoice.Rank): the order of the
// peers tied on what they hold, at the source and at a relay.
type PushTieBreak uint8

const (
	// TieDraws, the zero value, ranks by the Draws authority's rank, or 0 without one (ties go to
	// the larger peer).
	TieDraws PushTieBreak = iota
	// TieHash ranks by the node's own rank: the first 8 bytes, big-endian, of SHA-256 of the chunk's
	// group id, its index (4 bytes, big-endian) and the peer's node id (the host's NodeIDs), larger
	// first, so that the order of peers tied on what they hold may differ from chunk to chunk
	// (seacast-lite.md §5.3's tiebreak; seacast-rs hashes the chunk id's bytes instead). It replaces
	// a Draws authority's rank and keeps its draws. It acts only when the budget doesn't cover
	// every candidate (choosePush). At the source, which doesn't draw, the rank, then the larger
	// peer, decides which of the peers tied on demotion and count it targets. A relay with a budget
	// above 0 and a peer not demoted draws its targets among those at or below their median count
	// and fills any places left in rank order (lowerHalf), so with a uniform draw (the node's own)
	// the rank orders only that draw's pool and the peers behind it. A peer whose node id the host
	// doesn't know ranks 0.
	// NewNode panics when the host has no NodeIDs. Of the bindings, Waggle's always gives node ids
	// (it calls Driver.NodeIDs with its Config.NodeID, or DefaultNodeID); gossipsub's host has no
	// NodeIDs, so its New panics; stream's driver has NodeIDs but knows no id unless the application
	// calls Driver().NodeIDs before Run, and without that every rank is 0 (ties go to the larger
	// peer).
	TieHash
)

// PickOrder is the writer's choice of the next chunk among its normal lane (WriterConfig.Pick,
// seacast.md §4.12's choice): which of the entries that may go next goes. Whatever its value, a
// control-only head goes at once, and a source's own chunks (MarkOwn) go before the others; it
// chooses among the source's own chunks, and else among the others.
type PickOrder uint8

const (
	// PickQueued, the zero value, takes the queue's order: the earliest of the source's own chunks,
	// else the head.
	PickQueued PickOrder = iota
	// PickRarest is card 9's rarest first (seacast-lite.md §7.2's rarest [c9]): of the source's own
	// chunks, else of the chunks queued up to the first control-only entry, the one the fewest
	// peers hold goes, the earliest on a tie. A peer holds a chunk when what the writer knows it
	// holds (the holdings the node tells the writer) names the chunk's index. A binding's data
	// entry with no chunk (MarkData, as a stock publish) is no candidate, and the scan passes over
	// it; an entry with chunks, with a binding's data items or not, counts as its first chunk. An
	// entry that carries a relation beside its chunk is a candidate only if no earlier entry
	// carries one; and a replayed answer behind an entry it may not pass is none. The writer counts
	// each index's holders only with PickRarest. The deprecated WriterConfig.Rarest sets it too.
	PickRarest
)

// The faults of a strategy outside its type's set, which NewNode and NewWriter refuse.
var (
	errAskOrder     = errors.New("seacast: Config.AskOrder is not AskAsListed or AskRarest")
	errRetryPeer    = errors.New("seacast: Config.RetryPeer is not RetryUntried")
	errPushOrder    = errors.New("seacast: Config.PushOrder is not PushFewestHeld")
	errPushTieBreak = errors.New("seacast: Config.PushTieBreak is not TieDraws or TieHash")
	errPick         = errors.New("seacast: WriterConfig.Pick is not PickQueued or PickRarest")
)

// strategyErrs is the faults of c's strategies, in Config's field order.
func (c Config) strategyErrs() []error {
	var errs []error
	if c.AskOrder > AskRarest {
		errs = append(errs, errAskOrder)
	}
	if c.RetryPeer > RetryUntried {
		errs = append(errs, errRetryPeer)
	}
	if c.PushOrder > PushFewestHeld {
		errs = append(errs, errPushOrder)
	}
	if c.PushTieBreak > TieHash {
		errs = append(errs, errPushTieBreak)
	}
	return errs
}

// pickErr is the fault of c's Pick, or nil.
func (c WriterConfig) pickErr() error {
	if c.Pick > PickRarest {
		return errPick
	}
	return nil
}

// pickOrder is the writer's PickOrder: PickRarest with the deprecated Rarest, else Pick.
func (c WriterConfig) pickOrder() PickOrder {
	if c.Rarest {
		return PickRarest
	}
	return c.Pick
}
