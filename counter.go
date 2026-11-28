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
}
