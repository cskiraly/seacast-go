package seacast

// Counter names a rule the node applies, counted for a binding's metrics through Config.Counted.
type Counter = nodeRule

// Counters is the number of counters: each below it has a name (CounterName).
const Counters = int(nrRules)

// CounterName is c's name, unique among the counters; empty for a value past the last.
func CounterName(c Counter) string {
	if int(c) < len(counterNames) {
		return counterNames[c]
	}
	return ""
}

var counterNames = [nrRules]string{
	nrSourceHolding:    "SourceHolding",
	nrSourceLead:       "SourceLead",
	nrOriginAcked:      "OriginAcked",
	nrSourceStripe:     "SourceStripe",
	nrSourcePlan:       "SourcePlan",
	nrDefer:            "Defer",
	nrTieWait:          "TieWait",
	nrResume:           "Resume",
	nrGate:             "Gate",
	nrAccept:           "Accept",
	nrHolding:          "Holding",
	nrAck:              "Ack",
	nrForward:          "Forward",
	nrForwardRel:       "ForwardRel",
	nrOffer:            "Offer",
	nrOffered:          "Offered",
	nrPeerHas:          "PeerHas",
	nrRetry:            "Retry",
	nrPromise:          "Promise",
	nrLastResort:       "LastResort",
	nrAskParked:        "AskParked",
	nrHoldBack:         "HoldBack",
	nrHeartbeat:        "Heartbeat",
	nrGossip:           "Gossip",
	nrPace:             "Pace",
	nrServe:            "Serve",
	nrServeStore:       "ServeStore",
	nrExpiredDropped:   "ExpiredDropped",
	nrDupAcked:         "DupAcked",
	nrDupUnacked:       "DupUnacked",
	nrRejected:         "Rejected",
	nrIgnored:          "Ignored",
	nrThrottled:        "Throttled",
	nrDelivered:        "Delivered",
	nrSubscribed:       "Subscribed",
	nrRelationOpened:   "RelationOpened",
	nrJoinPush:         "JoinPush",
	nrDecoded:          "Decoded",
	nrKept:             "Kept",
	nrTied:             "Tied",
	nrReleased:         "Released",
	nrValidate:         "Validate",
	nrVerified:         "Verified",
	nrClaimNoted:       "ClaimNoted",
	nrProbeAsked:       "ProbeAsked",
	nrProbeNone:        "ProbeNone",
	nrProbeRefused:     "ProbeRefused",
	nrProbeNoVerdict:   "ProbeNoVerdict",
	nrVerdictPassed:    "VerdictPassed",
	nrClaimVerified:    "ClaimVerified",
	nrProbeKept:        "ProbeKept",
	nrProbeServed:      "ProbeServed",
	nrSlotRegress:      "SlotRegress",
	nrWindowExpired:    "WindowExpired",
	nrRepairGroup:      "RepairGroup",
	nrRepairPush:       "RepairPush",
	nrRepairNoInterest: "RepairNoInterest",
	nrRepairNotShort:   "RepairNotShort",
	nrForwardSender:    "ForwardSender",
	nrForwardBeyond:    "ForwardBeyond",
	nrSourceBeyond:     "SourceBeyond",
	nrFuture:           "Future",
	nrHeldBackRetried:  "HeldBackRetried",
	nrStopPullDeclined: "StopPullDeclined",
	// The promises and the park: a promise opened at an ask's write, one broken at its due, and the
	// peer it parked when it was not parked for the group already.
	nrPromiseOpened: "PromiseOpened",
	nrPromiseBroken: "PromiseBroken",
	nrParked:        "Parked",
	// The last resort: a timer armed, one that found every candidate's ask outstanding and waits
	// again, an ask it tried (before the queue takes it), and one the queue took to a parked peer.
	nrLastResortArmed:    "LastResortArmed",
	nrLastResortDeferred: "LastResortDeferred",
	nrLastResortAsk:      "LastResortAsk",
	nrParkedAsked:        "ParkedAsked",
	// An ask of a retry or a last resort to a peer past the chunk's ordered list (known from the
	// group's offers only), and a retry's ask.
	nrBeyondList: "BeyondList",
	nrOfferRetry: "OfferRetry",
	// A promise closed with its connection.
	nrPromiseClosedWithConn: "PromiseClosedWithConn",
	// The writer's (WriterConfig.Counted): a push no longer counted (refused, evicted or projected
	// away), an index owed as an offer, a chunk's answer owed, an owed index a write carried, and an
	// entry an expiry changed in a queue.
	nrUnpushed:       "Unpushed",
	nrOfferOwed:      "OfferOwed",
	nrAnswerOwed:     "AnswerOwed",
	nrOwedSent:       "OwedSent",
	nrExpiredDiscard: "ExpiredDiscard",
	// An offered index passed over because an ask of it to the offering peer is outstanding, and a
	// retry deferred because every announcer it could ask had an ask outstanding.
	nrAskOutstanding: "AskOutstanding",
	nrRetryDeferred:  "RetryDeferred",
	// drop_offer's: a promise closed with the offer that drew it, and a queued ask dropped with it.
	nrPromiseClosedWithOffer: "PromiseClosedWithOffer",
	nrAskDroppedWithOffer:    "AskDroppedWithOffer",
	// A standing request kept and one answered (serve_standing), and a WANT ignored past the asker's
	// groups not yet open (admitted_group).
	nrStandingKept:     "StandingKept",
	nrStandingServed:   "StandingServed",
	nrWantGroupRefused: "WantGroupRefused",
	// A decode's results: a chunk it stored as rebuilt (one the node held neither from the network
	// nor from a decode before), and a decode that ended failed while its group was still decoding.
	nrCellRebuilt:  "CellRebuilt",
	nrDecodeFailed: "DecodeFailed",
	// The writer's: a chunk its Cancel card dropped at the pop, the peer having come to hold it
	// since it was queued [c8].
	nrCancelled: "Cancelled",
	// The ask cap (Config.AskCap): an ask it held back, and one made once there was room again.
	nrAskCapHeld:   "AskCapHeld",
	nrAskCapRefill: "AskCapRefill",
	// One ask per peer per group (Config.OneAskPerPeer): an ask it held back (an offered index while
	// the offerer had an ask of the group open, or a retry put to wait with no announcer free; not
	// counted again when a later try finds none free), and one made when a peer came free for its
	// group.
	nrOneAskHeld:  "OneAskHeld",
	nrOneAskFreed: "OneAskFreed",
	// An offer ignored because its group, its gate shut, is past the peer's bound
	// (Config.OfferGroupsPerPeer), one per offer, whatever its indices: a diagnostic, which changes
	// nothing the node does.
	nrOfferUnadmitted: "OfferUnadmitted",
	// The writer's: a chunk its SendOnce dropped at the pop, the end's record holding it at
	// filtering: a copy was kept for the peer earlier, at this pop or at one whose write has not
	// failed (its write may still fail) (WriterConfig.SendOnce).
	nrSentOnce: "SentOnce",
	// A relay's forward past its group's push phase, the chunk offered only (Config.PushPhase); an
	// offer whose asks wait for its group's start delay, and a group's start timer that read its
	// ledger, whatever it then asked (Config.StartDelay).
	nrPushPhaseOver: "PushPhaseOver",
	nrStartDeferred: "StartDeferred",
	nrStartEnded:    "StartEnded",
	// A projection skipped because its group's slot is ahead of the node's (Config.LiveWindow): the
	// chunk fills its other groups, and opens, fills and forwards on that one no more than a chunk of
	// it received directly would (Future).
	nrFutureProjection: "FutureProjection",
}
