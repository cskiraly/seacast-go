// Package waggle is SEACAST's Waggle binding (seacast-bindings.md §3): SEACAST's message encoding
// carried in Waggle's ObjectPieces, on topics per object type.
//
// A [Binding] runs one node through package driver on a [gw.Waggle] that the application has set
// up on its libp2p host (go-waggle's libp2p.ConfigureHost). For each object type it runs, it makes
// the type's topic and, if Config.Split asks for one, its control topic, and subscribes to them.
// Config.Split says which messages go on the control topic: by default there is none, as §3 has it
// (SplitNone); with SplitControl every message but a chunk, as gattaca-com/pq-silver does; with
// SplitUrgent the node's urgent lane, its JOINs and holdings. The two ends of a link must run the
// same topics: SplitControl and SplitUrgent meet, SplitNone meets only itself.
//
// A peer's link comes up once Waggle can send to the peer on every topic, and goes down when it no
// longer can or the connection goes. When that is depends on the Waggle's stream direction: by
// default a peer's subscription opens the stream Waggle sends on, and with WithOutboundSendStreams
// (an option proposed to go-waggle) the node's own subscription does, when the peer connects. The
// node's JOIN, the first message on a new link, goes on the control topic, if there is one, and is
// the first the peer reads there. A type's two topics are separate streams, so what a peer sends on
// the type's topic is held until its JOIN has been read, where the node keeps its relations (within
// driver.EarlyFrames and driver.EarlyPeers). It is held again once the peer's connection goes, not
// when the binding takes a link down while the connection stays, since such a link may come back
// without a new JOIN from the peer (below). libp2p reports a disconnect late, and Waggle reports a
// message by peer, not by connection: a peer that is connected again by the time the binding hears
// of the disconnect keeps its old JOIN, and what Waggle read from a connection before it closed can
// still follow the next connection's JOIN.
//
// While the node has no link to a peer, or the link's sender has failed, the binding keeps what the
// peer sends (within driver.EarlyFrames and driver.EarlyPeers), and apart from it the peer's last
// JOIN of each type that the node would take, until it sees the peer disconnect. When a link comes
// up, the node gets those JOINs first, in Config.Types' order, then what was kept, in order. The
// peer's own link may have gone on, so that it sends no new JOIN, and the JOIN that started the
// peer's new link may have reached the link the binding was taking down.
// As with the gate, a peer that is connected again by the time the binding looks keeps its JOIN.
//
// Each message is one ObjectPieces (§3): objectID is the message's 35-byte group id, or the one
// byte 0x00 for JOIN, GRAFT and PRUNE, which name no group; piecesMetadata is the encoded message,
// or for a chunk its kind byte alone; pieces is a chunk's compressed body. A message that breaks
// these rules, or whose type is not its topic's, is dropped, and Config.Violation is told. The chunks
// of a type in Config.Attached are the type's to write and read (Attached): its piecesMetadata is
// the kind byte and the attachment the type writes, as pq-silver writes its aggregates.
//
// The binding has no mesh of its own: the node keeps its own relations, so the Node settings in its
// driver.Config set Relations. With more than one type the node sends a JOIN per type on each new
// link, each on its type's topic, and keeps each type's relations.
//
// What go-waggle's API leaves out limits the binding, which is experimental:
//   - A link comes up only once Waggle can send to the peer on every topic of every type, so a peer
//     that runs fewer types than the node gets no link. §3 brings a link up per type.
//   - Waggle reports a message written by peer and topic, with the context of the stream it went
//     on, not by message, and queues by peer, not by stream. A report from a stream Waggle has
//     replaced or stopped counts for no link, and a report from a new stream ends the link, whose
//     messages on the old one are lost. WriteTimeout is longer than go-waggle's own write deadline
//     (10 s), so a batch that timed out has no write left that could report later. A report that
//     Waggle's sender is slow to deliver can still count for the next link on the same stream, and
//     a batch that Send was queueing when its link went down may still reach a newer stream.
//   - The binding cannot reset a peer's Waggle stream. A violation is reported and the message
//     dropped, but the stream stays, and a link that failed a write can come back on the same stream.
//
// With WireEIP8529, the binding and package eip8529 depart from EIP-8529 in these places:
//   - The REJECTs that depend on what the peer told and sent before are counted (EIP8529Counts):
//     a chunk the peer sent before, which is dropped with the header it came with, a have that
//     lacks a chunk it announced, and a request of a chunk it announced or sent. The binding can't
//     tell which connection a message came on, so an honest peer would be rejected on a guess.
//     Config.EIP8529Rejects makes them violations.
//   - EIP-8529 doesn't say whether those rules span connections. The counts tell a fault within a
//     connection from one only across connections (Shrunk and ShrunkAcross, and so on). With
//     Config.EIP8529Rejects both are violations, as when the rules hold per peer.
//   - A message's have and request reach the node when the binding reads the message, while the
//     client's check of a header the message carries (eip8529.Checks.VerifyHeader) runs on its own.
//     If the header fails, the message is a violation, but they were used, whereas EIP-8529 uses
//     nothing of a dropped message. They are used too when the type ignores the message's chunk.
//     A have only decides what the node pushes to that peer and asks of it.
//   - A headerless chunk that comes while a header of its aggregate is under the client's check
//     waits for the check, checked against that header's root, where EIP-8529, whose checks are in
//     order, would hold the header by then or ignore the chunk. Ignoring it would lose it, as no
//     peer sends a chunk twice. A chunk whose branch fails that root is a violation even if the
//     header then fails. And a chunk that came with a header that fails can still be taken once
//     another header of the same aggregate passes: it waits in the node's deferred store, and is
//     checked against that header. So can a chunk that came with a header that waited for the
//     check and was replaced by another header of the same aggregate: that header is never checked.
//   - A peer that sent any piece the type read is taken to hold the header (Attached.Told), even one
//     the type ignored, and one in a message the binding refuses (a chunk the peer sent before, or a
//     have or request that breaks EIP-8529's rules), whereas, of what the peer sends, EIP-8529 counts
//     only a non-empty have and a valid chunk. An honest peer holds the header of what it relays, and
//     a peer that doesn't loses only the chunks it can't verify.
//   - A header can come to be held with no chunk. The EIP-8529 decode starts the client's check of a
//     carried header once the message stands, before the chunk goes to the driver; if the chunk then
//     goes because the peer's early frames are full (driver.EarlyFrames, driver.EarlyPeers, before
//     its link is up), the check goes on, and a header that passes is held. EIP-8529 has a node hold
//     the header of an aggregate only beside a chunk of it. The header passed the client's check, and
//     the node checks other peers' chunks against it.
//
// This package's name is also go-waggle's, so a program that imports both names one of them, as
// this package names go-waggle:
//
//	import (
//		"github.com/cskiraly/seacast-go/bindings/waggle"
//		gw "github.com/sukunrt/go-waggle/waggle"
//	)
package waggle

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"
	gw "github.com/sukunrt/go-waggle/waggle"

	seacast "github.com/cskiraly/seacast-go"
	"github.com/cskiraly/seacast-go/driver"
	"github.com/cskiraly/seacast-go/wire"
)

// The defaults a zero Config field takes.
const (
	DefaultSendQueue    = 16
	DefaultWriteTimeout = 15 * time.Second
	DefaultPoll         = 100 * time.Millisecond
	DefaultRelinkDelay  = time.Second
)

// MinWriteTimeout is the least WriteTimeout: go-waggle's write deadline for one message, 10 s, and
// a second more. A smaller one is raised to it.
const MinWriteTimeout = 11 * time.Second

// Config is a binding's settings.
type Config struct {
	// Driver is the node's settings.
	Driver driver.Config
	// Types is the object types the node runs: the payload alone; one other type, not a cell type
	// whose type projects, on a node without relations, whose Driver.Registry runs exactly it (the node takes every link as
	// joined on it, seacast.Config.LoneType, which New sets); or several types on a node with
	// relations, no control topic (Split) and a Driver.Registry that runs exactly them when New is
	// called. A type other than the payload, the columns and the rows must be in Attached. Nil: the
	// payload alone. The node sends its JOINs in the types' numbers' order; a new link
	// is handed the peer's kept JOINs in Types' order.
	Types []seacast.TypeID
	// Attached is the types of Types whose chunks the binding leaves to the type (Attached).
	Attached map[seacast.TypeID]Attached
	// TopicName is a type's topic, which carries its chunks. seacast-bindings.md §3 fixes a topic per
	// type but not its name. Nil: DefaultTopicName.
	TopicName func(seacast.TypeID) string
	// ControlTopicName is a type's control topic, which carries the messages Split puts there. Nil:
	// the type's TopicName and "/control".
	ControlTopicName func(seacast.TypeID) string
	// Split says which of a type's messages go on its control topic. Zero: SplitNone.
	Split Split
	// SendQueue is the messages in Waggle's queue to one peer on one topic. Zero: DefaultSendQueue.
	SendQueue int
	// WriteTimeout bounds the wait for a batch's messages to be written once queued: past it the
	// link goes down. Zero: DefaultWriteTimeout; at least MinWriteTimeout.
	WriteTimeout time.Duration
	// Poll is how often the binding looks for peers whose subscriptions came or went. Zero:
	// DefaultPoll.
	Poll time.Duration
	// RelinkDelay is the wait, after a link failed while its peer stayed subscribed, before the link
	// comes up again. Zero: DefaultRelinkDelay.
	RelinkDelay time.Duration
	// Violation, when set, is told of each message a peer sent that breaks §1 or §3 (an error that
	// is wire.ErrViolation): for the application's peer scoring. It must not block or call the
	// binding.
	Violation func(p peer.ID, err error)
	// Read, when set, is told of each message read from a peer that decodes, with the ObjectPieces it
	// came in, before the gate or the driver sees it, on the topic's reader. It must not block, call
	// the binding, or keep op. A measurement reads it: the bytes a peer sent, chunks and control
	// alike.
	Read func(from peer.ID, m wire.Message, op *pb.ObjectPieces)
	// Adopt, when set, is given each chunk read from a peer that decodes, before Read, the gate or the
	// driver sees it, on the topic's reader, and returns the chunk the node keeps: the same chunk, its
	// byte fields in arrays of the caller's choice. A simulation that runs many nodes in one process
	// keeps one copy of each chunk with it. The binding and the node never write into those fields,
	// and an array may be shared by any number of nodes as long as nobody else does. It must not
	// block or call the binding.
	Adopt func(c seacast.Chunk) seacast.Chunk
	// Written, when set, is told of each batch that carried chunks once Waggle reported it written,
	// with the peer and those chunks (driver.Driver.OnWritten). A measurement reads it.
	Written func(to peer.ID, chunks []driver.WrittenChunk)
	// NodeID is a peer's node id, from which a DERIVED interest is computed (seacast.NodeIDs): an
	// Ethereum node's discv5 id, from its application. Nil: DefaultNodeID. The node's own id,
	// Driver.Node.NodeID, is NodeID of the host's peer id where it is zero.
	NodeID func(peer.ID) seacast.NodeID
	// Trace, when set, is the node's trace (seacast.NodeOptions.Trace): told of each ask the node
	// makes and each chunk a peer's message carries, on the node's goroutine. It must not block or
	// call the binding. Driver.Node.Trace must then be nil.
	Trace func(seacast.TraceEvent[peer.ID])
	// Wire is the message format on the topics. Zero: WireSEACAST.
	Wire WireFormat
	// MaxFrameLen bounds a message read on the type's topics, its ObjectPieces' metadata and pieces
	// together: a longer one is a violation. Zero, or less than wire.MaxFrameLen: wire.MaxFrameLen,
	// the stream binding's frame, as before the field. Package wire still bounds each kind it
	// decodes, so a larger bound lets only an attached type's chunks, which the type encodes, and
	// unknown kinds, which are skipped, be longer: an attached type that carries a whole message in
	// one chunk needs it on every node that reads the type.
	MaxFrameLen int
	// EIP8529Rejects, with WireEIP8529, makes EIP-8529's REJECTs that depend on what the peer told
	// and sent before violations, on the same connection or across: a have that lacks a chunk the
	// peer announced, a chunk it sent before, and a request of a chunk it announced or sent. False,
	// the default: they are counted (EIP8529Counts) and such a chunk is dropped, since the binding
	// can't tell which connection a message came on (eipPeer).
	EIP8529Rejects bool
}

// Validate returns the faults of c that New returns: ErrSplit, ErrTypes or ErrWire for the first of
// the binding's own, else every fault of Driver.Writer (seacast.WriterConfig.Validate) and then every
// fault the node finds in the node's settings and the trace, joined (seacast.NewNodeWith), the trace
// given both as Trace and as Driver.Node.Trace among them.
func (c Config) Validate() error {
	_, err := New(nil, nil, c)
	return err
}

// DefaultNodeID is a peer's node id where the application gives none: SHA-256 of its peer id's
// bytes.
func DefaultNodeID(p peer.ID) seacast.NodeID { return sha256.Sum256([]byte(p)) }

// Split is how a type's messages are spread over its topics.
type Split uint8

const (
	// SplitNone puts all of a type's messages on its topic, as seacast-bindings.md §3 has it, with no
	// control topic.
	SplitNone Split = iota
	// SplitControl puts a type's chunks on its topic and every other message on its control topic,
	// as gattaca-com/pq-silver does.
	SplitControl
	// SplitUrgent puts the node's urgent lane on the control topic: JOINs and holdings (HAVEs without
	// the offer flag, seacast.md §4.11). Every other message, an offer among them, goes on the type's
	// topic with the chunks. It only regroups the messages: the driver hands the binding one batch per
	// link at a time and each is written before the next begins, so a holding still waits for the
	// chunk being written.
	SplitUrgent
)

// ErrSplit is a Config whose Split the binding can't run: none of the three, or a control topic on a
// node that runs several types.
var ErrSplit = errors.New("waggle: a Split the binding can't run")

// DefaultTopicName is the topic of type t: "/seacast/2.0.0/type/" and t's number.
func DefaultTopicName(t seacast.TypeID) string { return fmt.Sprintf("/seacast/2.0.0/type/%d", t) }

// DefaultControlTopicName is the control topic of type t: its DefaultTopicName and "/control".
func DefaultControlTopicName(t seacast.TypeID) string { return DefaultTopicName(t) + "/control" }

// Binding is one node on one Waggle.
type Binding struct {
	cfg    Config
	h      host.Host
	w      *gw.Waggle
	d      *driver.Driver[peer.ID]
	topics []*gw.Topic // Run's; topicTypes[i] is topic i's type
	// ctx is Run's, set before any goroutine of the binding starts: the driver's calls take it, so
	// a call waits for the node no longer than the binding lives.
	ctx context.Context

	// topicTypes, topicNames and controls list the topics in cfg.Types' order: per type its topic
	// and then, unless cfg.Split is SplitNone, its control topic, the one controls marks.
	topicTypes []seacast.TypeID
	topicNames []string
	controls   []bool

	gate *gate    // nil with SplitNone
	eip  *eipWire // nil but with WireEIP8529

	// The watch alone changes links. mu guards the maps and is never held across a driver call, so
	// Peers and Waggle's callbacks never wait for the node.
	mu      sync.Mutex
	senders map[peer.ID]*sender   // each linked peer's outgoing side
	resting map[peer.ID]time.Time // peers whose link failed, and when it may come up again

	// jmu serializes what the driver gets from a peer, read or kept, with the binding's delivery
	// state; it is held across those driver calls, and never taken under mu. linked is the sender
	// of each peer whose messages go to the driver while the sender lives. joins is each peer's
	// last JOIN the node would take, and early what else the peer sent meanwhile; a new link gets
	// both, in that order.
	jmu    sync.Mutex
	linked map[peer.ID]*sender
	joins  map[peer.ID]map[seacast.TypeID]wire.Join
	early  map[peer.ID][]wire.Message

	// A test's view of each message the readers take, and of each one the driver gets.
	onRead, onHand atomic.Pointer[func(peer.ID, wire.Message)]
}

// typesOf is a Registry seen through the types the binding runs.
type typesOf struct {
	r     seacast.Registry
	types []seacast.TypeID
}

func (o typesOf) Type(t seacast.TypeID) (seacast.ObjectType, bool) {
	if !slices.Contains(o.types, t) {
		return nil, false
	}
	return o.r.Type(t)
}

// ErrTypes is a Config whose types the binding can't run: none; one other than the payload that is a
// cell type whose type projects, or on a node with relations or without a Registry; several on a node
// without relations or without a Registry; a type twice; one without a chunk kind of package wire's
// that isn't attached (or is attached to nil); an attached type not among them; a Driver.Node.LoneType that isn't Types'
// one type; or a Registry that runs a type outside them (or, with several or one other than the
// payload, lacks one of them).
var ErrTypes = errors.New("waggle: inconsistent types")

// cellProjects says whether t is a cell type whose type in r projects (seacast.Projector): its cells
// may then fill groups of the other cell type.
func cellProjects(r seacast.Registry, t seacast.TypeID) bool {
	if t != seacast.TypeColumn && t != seacast.TypeRow {
		return false
	}
	ot, ok := r.Type(t)
	_, projects := ot.(seacast.Projector)
	return ok && projects
}

// New makes a binding of w, the Waggle on h. The node runs once Run is called. It gives ErrTypes
// for a Config whose Types, Attached and driver Registry disagree, and the faults of Driver.Writer
// (seacast.WriterConfig.Validate) and of the node's settings that seacast.NewNodeWith returns.
func New(h host.Host, w *gw.Waggle, cfg Config) (*Binding, error) {
	if cfg.Split > SplitUrgent {
		return nil, fmt.Errorf("%w: unknown value %d", ErrSplit, cfg.Split)
	}
	if cfg.Types == nil {
		cfg.Types = []seacast.TypeID{seacast.TypePayload}
	}
	// The binding keeps its own copies: its readers and senders read both while it runs.
	cfg.Types, cfg.Attached = slices.Clone(cfg.Types), maps.Clone(cfg.Attached)
	// A node runs the payload alone, as before it ran several types; several types with its own
	// relations: it then sends a JOIN per type and counts a link joined per type, which a node without
	// relations doesn't; or, without relations, one type other than the payload, which it takes every
	// link as joined on (seacast.Config.LoneType) and its Registry must run. A cell of a type that
	// projects (seacast.Projector) may fill the other cell type's groups, so such a type doesn't run
	// without the other's topic; a cell type that doesn't project does. The
	// gate of a control topic, with relations, waits for one JOIN per peer, so it takes the payload
	// alone; without relations there is no gate, and a lone type may have a control topic as the
	// payload may.
	several := len(cfg.Types) > 1
	lone := len(cfg.Types) == 1 && cfg.Types[0] != seacast.TypePayload
	switch {
	case len(cfg.Types) == 0:
		return nil, fmt.Errorf("%w: no type", ErrTypes)
	case lone && cfg.Driver.Node.Relations:
		return nil, fmt.Errorf("%w: type %d alone with relations", ErrTypes, cfg.Types[0])
	case lone && cfg.Driver.Registry == nil:
		return nil, fmt.Errorf("%w: type %d alone without a Registry", ErrTypes, cfg.Types[0])
	case lone && cellProjects(cfg.Driver.Registry, cfg.Types[0]):
		return nil, fmt.Errorf("%w: cell type %d alone, projecting", ErrTypes, cfg.Types[0])
	case cfg.Driver.Node.LoneType != seacast.TypePayload && (!lone || cfg.Driver.Node.LoneType != cfg.Types[0]):
		return nil, fmt.Errorf("%w: Driver.Node.LoneType %d, which Types doesn't run alone", ErrTypes, cfg.Driver.Node.LoneType)
	case several && !cfg.Driver.Node.Relations:
		return nil, fmt.Errorf("%w: several types without relations", ErrTypes)
	case several && cfg.Driver.Registry == nil:
		return nil, fmt.Errorf("%w: several types without a Registry", ErrTypes)
	case several && cfg.Split != SplitNone:
		return nil, fmt.Errorf("%w: a control topic with several types", ErrSplit)
	}
	for i, t := range cfg.Types {
		if slices.Contains(cfg.Types[:i], t) {
			return nil, fmt.Errorf("%w: type %d twice", ErrTypes, t)
		}
		// Package wire encodes the chunks of the payload, the columns and the rows; any other type's
		// go only through its Attached. Unattached, or attached to nil, each of its chunks would fail
		// to encode and take the link down.
		if cfg.Attached[t] == nil && t != seacast.TypePayload && t != seacast.TypeColumn && t != seacast.TypeRow {
			return nil, fmt.Errorf("%w: type %d has no chunk kind and is not attached", ErrTypes, t)
		}
	}
	if lone {
		cfg.Driver.Node.LoneType = cfg.Types[0]
	}
	for t := range cfg.Attached {
		if !slices.Contains(cfg.Types, t) {
			return nil, fmt.Errorf("%w: attached type %d not among the types", ErrTypes, t)
		}
	}
	// EIP-8529's format names one object type by its topic, with no JOIN to send: one attached type,
	// run alone on a node without relations, with no control topic.
	var eip *eipWire
	switch cfg.Wire {
	case WireSEACAST:
	case WireEIP8529:
		ids, ok := cfg.Attached[cfg.Types[0]].(ObjectIDs)
		switch { // a lone type runs without relations, which the types' check above holds to
		case !lone:
			return nil, fmt.Errorf("%w: EIP-8529's format runs one type other than the payload", ErrWire)
		case cfg.Split != SplitNone:
			return nil, fmt.Errorf("%w: EIP-8529's format with a control topic", ErrWire)
		case !ok:
			return nil, fmt.Errorf("%w: type %d is not attached as ObjectIDs", ErrWire, cfg.Types[0])
		}
		eip = newEIPWire(cfg.Types[0], ids, cfg.EIP8529Rejects)
		// A group the node decoded is held whole, and one that expired not at all: a new link
		// announces what is held (eipWire.announcement).
		inner, reg := cfg.Driver.Events, cfg.Driver.Registry
		cfg.Driver.Events = func(ev seacast.NodeEvent) {
			switch {
			case ev.Group.Type() != eip.t:
			case ev.Kind == seacast.EventDecoded:
				if ot, ok := reg.Type(eip.t); ok {
					eip.decoded(ev.Group, ot.IndexCount(ev.Group))
				}
			case ev.Kind == seacast.EventExpired:
				eip.expired(ev.Group)
			}
			if inner != nil {
				inner(ev)
			}
		}
	default:
		return nil, fmt.Errorf("%w: unknown value %d", ErrWire, cfg.Wire)
	}
	if len(cfg.Attached) > 0 {
		cfg.Driver.ChunkID = chunkIDs(cfg.Attached, cfg.Driver.ChunkID)
	}
	// The Registry runs no type outside Types, and with several types, or one other than the payload,
	// each of them: the payload alone may still be registered later, as before.
	if r := cfg.Driver.Registry; r != nil {
		for t := range 256 {
			_, ok := r.Type(seacast.TypeID(t))
			if run := slices.Contains(cfg.Types, seacast.TypeID(t)); ok && !run || !ok && run && (several || lone) {
				return nil, fmt.Errorf("%w: the Registry and the types differ on type %d", ErrTypes, t)
			}
		}
		// The node sees the Registry through Types: a type it gains later, which has no topic here,
		// stays outside the node, and the payload registered late is found when it is.
		cfg.Driver.Registry = typesOf{r, cfg.Types}
	}
	if cfg.TopicName == nil {
		cfg.TopicName = DefaultTopicName
	}
	if cfg.ControlTopicName == nil {
		topic := cfg.TopicName
		cfg.ControlTopicName = func(t seacast.TypeID) string { return topic(t) + "/control" }
	}
	var types []seacast.TypeID
	var names []string
	var controls []bool
	for _, t := range cfg.Types {
		types, names, controls = append(types, t), append(names, cfg.TopicName(t)), append(controls, false)
		if cfg.Split != SplitNone {
			types, names, controls = append(types, t), append(names, cfg.ControlTopicName(t)), append(controls, true)
		}
	}
	var g *gate
	if cfg.Split != SplitNone && cfg.Driver.Node.Relations {
		g = newGate() // without relations no node sends a JOIN to wait for
	}
	if cfg.SendQueue == 0 {
		cfg.SendQueue = DefaultSendQueue
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = DefaultWriteTimeout
	}
	cfg.WriteTimeout = max(cfg.WriteTimeout, MinWriteTimeout)
	if cfg.Poll == 0 {
		cfg.Poll = DefaultPoll
	}
	if cfg.RelinkDelay == 0 {
		cfg.RelinkDelay = DefaultRelinkDelay
	}
	if cfg.NodeID == nil {
		cfg.NodeID = DefaultNodeID
	}
	if cfg.Driver.Node.NodeID == (seacast.NodeID{}) && h != nil {
		cfg.Driver.Node.NodeID = cfg.NodeID(h.ID())
	}
	d, err := driver.NewWith(cfg.Driver, seacast.NodeOptions[peer.ID]{Trace: cfg.Trace})
	if err != nil {
		return nil, err
	}
	if cfg.Written != nil {
		d.OnWritten(cfg.Written)
	}
	d.NodeIDs(cfg.NodeID)
	return &Binding{
		cfg:        cfg,
		h:          h,
		w:          w,
		d:          d,
		topicTypes: types,
		topicNames: names,
		controls:   controls,
		gate:       g,
		eip:        eip,
		senders:    map[peer.ID]*sender{},
		resting:    map[peer.ID]time.Time{},
		linked:     map[peer.ID]*sender{},
		joins:      map[peer.ID]map[seacast.TypeID]wire.Join{},
		early:      map[peer.ID][]wire.Message{},
	}, nil
}

// topicOf is the index of the topic that carries m, of type t.
func (b *Binding) topicOf(m wire.Message, t seacast.TypeID) int {
	for i, tt := range b.topicTypes {
		if tt != t {
			continue
		}
		if b.onControl(m) {
			return i + 1
		}
		return i
	}
	return -1
}

// onControl reports whether cfg.Split puts m on its type's control topic.
func (b *Binding) onControl(m wire.Message) bool {
	switch b.cfg.Split {
	case SplitControl:
		_, chunk := m.(wire.Chunk)
		return !chunk
	case SplitUrgent:
		return urgent(m)
	}
	return false
}

// urgent reports whether the node puts m on its urgent lane (seacast.md §4.11): a JOIN, or a HAVE
// without the offer flag.
func urgent(m wire.Message) bool {
	switch m := m.(type) {
	case wire.Join:
		return true
	case wire.Have:
		return !m.Offer
	}
	return false
}

// Driver is the binding's driver, for what the application asks of the node: Publish, and Do for
// the rest.
func (b *Binding) Driver() *driver.Driver[peer.ID] { return b.d }

// Peers is the peers whose links are up, in no order.
func (b *Binding) Peers() []peer.ID {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Collect(maps.Keys(b.senders))
}

// Run makes the binding's topics and subscribes to them, runs the node until ctx ends, and then
// takes every link down, closes the topics and returns ctx's error. If a topic can't be made, the
// node stops at once, so the driver's calls return driver.ErrStopped, and Run returns the error.
// Run is called once.
func (b *Binding) Run(ctx context.Context) error {
	b.ctx = ctx
	for i, name := range b.topicNames {
		topic, err := b.w.NewTopic(name, b.cfg.SendQueue, func(ctx context.Context, p peer.ID) {
			b.written(i, ctx, p)
		})
		if err != nil {
			for _, t := range b.topics {
				t.Close()
			}
			stopped, stop := context.WithCancel(ctx)
			stop()
			b.d.Run(stopped)
			return fmt.Errorf("waggle: topic %q of type %d: %w", name, b.topicTypes[i], err)
		}
		b.topics = append(b.topics, topic)
	}
	var wg sync.WaitGroup
	if b.gate != nil {
		gone := make(chan struct{}, 1)
		nb := &network.NotifyBundle{DisconnectedF: func(network.Network, network.Conn) {
			select {
			case gone <- struct{}{}:
			default: // a prune is due already
			}
		}}
		b.h.Network().Notify(nb)
		defer b.h.Network().StopNotify(nb)
		wg.Go(func() { b.pruneGate(ctx, gone) })
	}
	if b.eip != nil {
		nb := b.eipNotifee()
		b.h.Network().Notify(nb)
		defer b.h.Network().StopNotify(nb)
	}
	for i, t := range b.topics {
		t.Subscribe()
		wg.Go(func() { b.read(i, t) })
	}
	wg.Go(func() { b.watch(ctx) })
	err := b.d.Run(ctx)
	for _, t := range b.topics {
		t.Close() // ends read: ReceiveMessage returns
	}
	wg.Wait()
	return err
}

// pruneGate prunes the gate after each disconnect that gone reports. It runs apart from libp2p's
// notifications, which it would hold up: a prune waits for the gate, and a reader holds the gate
// while the driver takes a message.
func (b *Binding) pruneGate(ctx context.Context, gone <-chan struct{}) {
	connected := func(p peer.ID) bool { return b.h.Network().Connectedness(p) == network.Connected }
	for {
		select {
		case <-ctx.Done():
			return
		case <-gone:
			b.gate.prune(connected)
		}
	}
}

// watch brings a peer's link up once Waggle can send to the peer on every topic, and takes it down
// when it no longer can or the connection goes, looking every Poll.
func (b *Binding) watch(ctx context.Context) {
	tick := time.NewTicker(b.cfg.Poll)
	defer tick.Stop()
	due := map[peer.ID]bool{} // peers for drop
	var swept time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		now := time.Now()
		if b.eip != nil && now.Sub(swept) >= time.Second {
			b.eip.sweep() // what the binding keeps of a group goes once it is no longer Live
			swept = now
		}
		peers := b.h.Network().Peers()
		for _, p := range peers {
			sub := b.subscribed(p)
			b.mu.Lock()
			s := b.senders[p]
			rest, resting := b.resting[p]
			b.mu.Unlock()
			switch {
			case s == nil && sub && (!resting || now.After(rest)):
				b.linkUp(p)
			case s != nil && !sub:
				b.linkDown(p, s)
			}
		}
		b.mu.Lock()
		for p, s := range b.senders {
			if b.h.Network().Connectedness(p) != network.Connected {
				delete(b.senders, p) // gone from Peers at once,
				s.die()              // and what p sends is kept from now on
				due[p] = true
			}
		}
		for p, t := range b.resting {
			if now.After(t) {
				delete(b.resting, p)
			}
		}
		b.mu.Unlock()
		// A delivery holds jmu while it waits for the node: the watch never waits for it, so that its
		// next look at the peers comes on time.
		if !b.jmu.TryLock() {
			continue
		}
		for _, ps := range [][]peer.ID{slices.Collect(maps.Keys(b.linked)), slices.Collect(maps.Keys(b.joins)),
			slices.Collect(maps.Keys(b.early))} {
			for _, p := range ps {
				if b.h.Network().Connectedness(p) != network.Connected {
					due[p] = true
				}
			}
		}
		for p := range due {
			b.drop(p)
		}
		clear(due)
		b.jmu.Unlock()
	}
}

// drop takes p's link down if its sender is no longer p's, and forgets what the binding keeps for p
// if p is not connected. That look is under jmu, so that what p sent before it goes too. jmu is held.
func (b *Binding) drop(p peer.ID) {
	if s := b.linked[p]; s != nil {
		b.mu.Lock()
		retired := b.senders[p] != s
		b.mu.Unlock()
		if retired {
			delete(b.linked, p)
			b.d.LinkDown(b.ctx, p)
		}
	}
	if b.h.Network().Connectedness(p) != network.Connected {
		delete(b.joins, p)
		delete(b.early, p)
	}
}

// eipNotifee has each connection to a peer that opens or closes start a new connection's record of
// what the peer tells and sends (eipPeer).
func (b *Binding) eipNotifee() *network.NotifyBundle {
	return &network.NotifyBundle{
		ConnectedF:    func(_ network.Network, c network.Conn) { b.eip.connection(c.RemotePeer()) },
		DisconnectedF: func(_ network.Network, c network.Conn) { b.eip.connection(c.RemotePeer()) },
	}
}

// subscribed reports whether Waggle can send to p on every topic.
func (b *Binding) subscribed(p peer.ID) bool {
	for _, t := range b.topics {
		if _, err := t.GetPeerCapacity(p); err != nil {
			return false
		}
	}
	return true
}

func (b *Binding) linkUp(p peer.ID) {
	s := &sender{b: b, p: p, sent: make([]int, len(b.topics)), done: make([]int, len(b.topics)),
		streams: make([]context.Context, len(b.topics)), progress: make(chan struct{}, 1),
		dead: make(chan struct{})}
	s.die = sync.OnceFunc(func() { close(s.dead) })
	b.mu.Lock()
	if b.senders[p] != nil {
		b.mu.Unlock()
		return
	}
	b.senders[p] = s // before LinkUp, so the link's first writes report to s; before jmu, for Peers
	b.mu.Unlock()
	b.tellLinked(p) // before the link's first write
	if b.eip != nil {
		s.announce(b.eip.announcement(p)) // before the driver's first batch
	}
	b.jmu.Lock()
	defer b.jmu.Unlock()
	if b.d.LinkUp(b.ctx, p, s) != nil {
		b.mu.Lock()
		if b.senders[p] == s {
			delete(b.senders, p)
		}
		b.mu.Unlock()
		return
	}
	b.linked[p] = s
	var kept []wire.Message
	for _, t := range b.cfg.Types {
		if j, ok := b.joins[p][t]; ok {
			kept = append(kept, j)
		}
	}
	kept = append(kept, b.early[p]...)
	delete(b.early, p)
	for _, m := range kept {
		if b.hand(p, m) != nil {
			return // the driver stopped
		}
	}
}

func (b *Binding) linkDown(p peer.ID, s *sender) {
	b.mu.Lock()
	if b.senders[p] != s {
		b.mu.Unlock()
		return
	}
	delete(b.senders, p) // before jmu, for Peers
	b.mu.Unlock()
	b.jmu.Lock()
	defer b.jmu.Unlock()
	delete(b.linked, p)
	b.d.LinkDown(b.ctx, p)
}

// unlink ends s's link in the binding's view, before the driver takes it down after a failed Send:
// what p sends from then on is kept for p's next link.
func (b *Binding) unlink(p peer.ID, s *sender) {
	b.jmu.Lock()
	defer b.jmu.Unlock()
	if b.linked[p] == s {
		delete(b.linked, p)
	}
}

// deliver hands the driver m, read from p, while p's linked sender lives, and otherwise keeps it for
// p's next link. A JOIN the node would take is kept as p's last, and then not among the messages.
func (b *Binding) deliver(p peer.ID, m wire.Message) error {
	_, err := b.deliverKept(p, m)
	return err
}

// deliverKept is deliver that also reports whether m reached the driver or was kept for p's next
// link: false is a message dropped, its peer's early frames full.
func (b *Binding) deliverKept(p peer.ID, m wire.Message) (bool, error) {
	if f := b.onRead.Load(); f != nil {
		(*f)(p, m)
	}
	b.jmu.Lock()
	defer b.jmu.Unlock()
	j, join := m.(wire.Join)
	join = join && b.takes(j)
	if join {
		if b.joins[p] == nil {
			b.joins[p] = map[seacast.TypeID]wire.Join{}
		}
		b.joins[p][j.ObjectType] = j
	}
	if s := b.linked[p]; s != nil && s.alive() {
		return true, b.hand(p, m)
	}
	if join {
		return true, nil // the next link gets it first
	}
	kept, ok := b.early[p]
	if (ok || len(b.early) < driver.EarlyPeers) && len(kept) < driver.EarlyFrames {
		b.early[p] = append(kept, m)
		return true, nil
	}
	return false, nil
}

// readEIP hands the driver, in order, each message an ObjectPieces p sent in EIP-8529's format stands
// for (one topic, no gate), and reports a violation. A chunk dropped before the driver is forgotten,
// so p may send it again. Its error is the driver's stop.
func (b *Binding) readEIP(p peer.ID, op *pb.ObjectPieces) error {
	msgs, err := b.eip.decode(p, op)
	if err != nil {
		if errors.Is(err, wire.ErrViolation) && b.cfg.Violation != nil {
			b.cfg.Violation(p, err)
		}
		return nil
	}
	for _, m := range msgs {
		m = b.adopt(m)
		if b.cfg.Read != nil {
			b.cfg.Read(p, m, op)
		}
		kept, err := b.deliverKept(p, m)
		if err != nil {
			return err
		}
		if c, ok := m.(wire.Chunk); ok && !kept {
			b.eip.forget(p, c.Group, c.Index)
		}
	}
	return nil
}

// hand gives the driver m from p, a frame of its own (§3). jmu is held.
func (b *Binding) hand(p peer.ID, m wire.Message) error {
	if f := b.onHand.Load(); f != nil {
		(*f)(p, m)
	}
	return b.d.Receive(b.ctx, p, seacast.Frame{m})
}

// takes reports whether the node would take j, as the node's Relations.OnJoin checks: a JOIN for one
// of its types, with the node's colours and fork digest.
func (b *Binding) takes(j wire.Join) bool {
	n := b.cfg.Driver.Node
	return slices.Contains(b.cfg.Types, j.ObjectType) && j.Colours == n.RelationParams.M && j.ForkDigest == n.ForkDigest
}

// failed drops s, p's outgoing side, after a batch of it failed or its stream changed; its Send
// fails from then on, so the driver takes the link down. The link comes up again after
// RelinkDelay if p is still subscribed.
func (b *Binding) failed(p peer.ID, s *sender) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s.die()
	if b.senders[p] == s {
		delete(b.senders, p)
		b.resting[p] = time.Now().Add(b.cfg.RelinkDelay)
	}
}

// written is topic i's report that a message to p was written on the stream whose context is ctx
// (go-waggle's onSendComplete). A stream Waggle has replaced or stopped has its context ended.
func (b *Binding) written(i int, ctx context.Context, p peer.ID) {
	if ctx.Err() != nil {
		return
	}
	b.mu.Lock()
	s := b.senders[p]
	b.mu.Unlock()
	if s != nil {
		s.written(i, ctx)
	}
}

// adopt is m, or for a chunk what Config.Adopt gives.
func (b *Binding) adopt(m wire.Message) wire.Message {
	if c, ok := m.(wire.Chunk); ok && b.cfg.Adopt != nil {
		return b.cfg.Adopt(c)
	}
	return m
}

// read hands each message read on topic i, through the gate, to deliver.
func (b *Binding) read(i int, t *gw.Topic) {
	for {
		p, op := t.ReceiveMessage()
		if op == nil {
			return // the topic closed
		}
		if b.eip != nil {
			if b.readEIP(p, op) != nil {
				return
			}
			continue
		}
		m, skip, err := b.decode(p, b.topicTypes[i], op)
		if err != nil {
			if errors.Is(err, wire.ErrViolation) && b.cfg.Violation != nil {
				b.cfg.Violation(p, err)
			}
			continue
		}
		m = b.adopt(m)
		if b.cfg.Read != nil && m != nil {
			b.cfg.Read(p, m, op)
		}
		if skip {
			continue
		}
		deliver := func(m wire.Message) error { return b.deliver(p, m) }
		if b.gate != nil {
			err = b.gate.read(p, !b.controls[i], m, deliver)
		} else {
			err = deliver(m)
		}
		if err != nil {
			return
		}
	}
}

var _ driver.SizingSender = (*sender)(nil)

// sender is a link's outgoing side. It queues each message with Waggle on its type's topic, and
// counts per topic the messages queued and those written.
type sender struct {
	b        *Binding
	p        peer.ID
	sendMu   sync.Mutex // held by a batch, and by the link's announcement until it is queued
	mu       sync.Mutex
	sent     []int
	done     []int
	streams  []context.Context // per topic, the stream the link's first written message went on
	progress chan struct{}     // a message was written
	dead     chan struct{}     // closed once the sender failed
	die      func()            // closes dead, once
}

// written counts one of topic i's messages written on the stream whose context is ctx, never more
// than were queued. A message written on another stream than the link's first ends the link. The
// context is checked again here, under s.mu, since Waggle may have replaced the stream after
// Binding.written looked.
func (s *sender) written(i int, ctx context.Context) {
	s.mu.Lock()
	switch {
	case ctx.Err() != nil:
		s.mu.Unlock()
		return
	case s.streams[i] == nil:
		s.streams[i] = ctx
	case s.streams[i] != ctx:
		s.mu.Unlock()
		s.b.failed(s.p, s)
		return
	}
	if s.done[i] < s.sent[i] {
		s.done[i]++
	}
	s.mu.Unlock()
	select {
	case s.progress <- struct{}{}:
	default:
	}
}

// alive reports whether s has not failed.
func (s *sender) alive() bool {
	select {
	case <-s.dead:
		return false
	default:
		return true
	}
}

// queued is topic i's messages queued and not yet written.
func (s *sender) queued(i int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sent[i] - s.done[i]
}

var (
	errTimeout = errors.New("waggle: messages not written in time")
	errNoTopic = errors.New("waggle: a message of a type the binding has no topic for")
	errFailed  = errors.New("waggle: the link failed")
	// errPastDeadline is a message whose group ended while it waited for room (eipWire.handoff).
	errPastDeadline = errors.New("waggle: the message's group is past its deadline")
)

// Send queues msgs, each as one ObjectPieces on its type's topic, and returns once Waggle has
// written them all (driver.Sender). A topic's queue to the peer holds at most SendQueue messages. A
// batch that fails while the link is up fails the sender, so the link comes up again after
// RelinkDelay.
func (s *sender) Send(ctx context.Context, msgs []wire.Message) error {
	_, err := s.SendSkipping(ctx, msgs)
	return err
}

// SendSkipping is Send that also returns the positions in msgs of the messages their attached type
// did not write to the peer (driver.SkippingSender): the driver gives those chunks' room back at
// once.
func (s *sender) SendSkipping(ctx context.Context, msgs []wire.Message) ([]int, error) {
	skipped, _, err := s.SendSized(ctx, msgs)
	return skipped, err
}

// SendSized is SendSkipping that also returns each message's data bytes (driver.SizingSender): its
// ObjectPieces' metadata after the kind byte, and its pieces. For a chunk of an attached type that
// is its attachment and pieces, which package wire can't give the driver; for any other chunk it is
// its encoding less the kind byte, as the driver counts it.
func (s *sender) SendSized(ctx context.Context, msgs []wire.Message) ([]int, []int, error) {
	skipped, sizes, err := s.send(ctx, msgs)
	if err != nil && ctx.Err() == nil {
		s.b.failed(s.p, s)
		s.b.unlink(s.p, s) // the driver takes the link down once Send returns
	}
	return skipped, sizes, err
}

func (s *sender) send(ctx context.Context, msgs []wire.Message) (skipped, sizes []int, err error) {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	sizes = make([]int, len(msgs))
	for k, m := range msgs {
		if err := ctx.Err(); err != nil {
			return skipped, sizes, err // a link that went down writes nothing more, not even to its type
		}
		op, t, err := s.b.encode(s.p, m)
		if err != nil {
			return skipped, sizes, err
		}
		if op == nil {
			skipped = append(skipped, k) // its type does not write it to the peer now
			continue
		}
		sizes[k] = max(len(op.GetPiecesMetadata())-1, 0) + len(op.GetPieces())
		err = s.queue(ctx, m, t, op)
		if errors.Is(err, errPastDeadline) {
			// Its group ended while it waited for room: the peer no longer takes it, and it is
			// not written to the peer now.
			if c, ok := m.(wire.Chunk); ok {
				s.b.eip.release(s.p, c.Group, c.Index)
			}
			sizes[k] = 0
			skipped = append(skipped, k)
			continue
		}
		if err != nil {
			// The peer never gets op, on this link or on one that came up meanwhile. A type that
			// wrote it takes it as written, so a claim it carried must go with the type's next
			// write; for any other message the notice costs at most a claim written again.
			s.b.tellLinked(s.p)
			if c, ok := m.(wire.Chunk); ok && s.b.eip != nil {
				s.b.eip.release(s.p, c.Group, c.Index) // not sent to the peer: it may go later
			}
			return skipped, sizes, err
		}
	}
	return skipped, sizes, s.await(ctx, func() bool {
		for i := range s.sent {
			if s.queued(i) > 0 {
				return false
			}
		}
		return true
	})
}

// queue hands op, message m's form on type t's topic, to Waggle once the topic's queue to the peer
// has room.
func (s *sender) queue(ctx context.Context, m wire.Message, t seacast.TypeID, op *pb.ObjectPieces) error {
	i := s.b.topicOf(m, t)
	if i < 0 {
		return errNoTopic
	}
	if err := s.await(ctx, func() bool { return s.queued(i) < s.b.cfg.SendQueue }); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err // the link went down: Waggle would queue to the peer's next stream
	}
	select {
	case <-s.dead:
		return errFailed
	default:
	}
	send := func() {
		s.mu.Lock()
		s.sent[i]++
		s.mu.Unlock()
		s.b.topics[i].SendMessage(s.p, op)
	}
	if s.b.eip != nil {
		if !s.b.eip.handoff(s.p, m, op, send) { // in order, with what p was told by then
			return errPastDeadline
		}
		return nil
	}
	send()
	return nil
}

// announce hands Waggle ops, a new link's first messages (eipWire.announcement), before any batch
// of the driver's: sendMu is taken here and held until they are queued, so the link's first Send
// waits for them. It stops once s is no longer p's sender, and fails s if one can't be queued.
func (s *sender) announce(ops []announced) {
	if len(ops) == 0 {
		return
	}
	s.sendMu.Lock()
	go func() {
		defer s.sendMu.Unlock()
		for _, a := range ops {
			s.b.mu.Lock()
			current := s.b.senders[s.p] == s
			s.b.mu.Unlock()
			if !current {
				return
			}
			if err := s.queue(s.b.ctx, wire.Have{Group: a.g}, s.b.eip.t, a.op); err != nil {
				s.b.failed(s.p, s)
				return
			}
		}
	}()
}

// await waits until ok holds, ctx ends, or WriteTimeout passes with no message written.
func (s *sender) await(ctx context.Context, ok func() bool) error {
	t := time.NewTimer(s.b.cfg.WriteTimeout)
	defer t.Stop()
	for !ok() {
		select {
		case <-s.progress:
			t.Reset(s.b.cfg.WriteTimeout)
		case <-ctx.Done():
			return ctx.Err()
		case <-s.dead:
			return errFailed
		case <-t.C:
			return errTimeout
		}
	}
	return nil
}

// noGroup is the objectID of JOIN, GRAFT and PRUNE, which name no group: a new slice each time,
// since the caller owns an ObjectPieces.
func noGroup() []byte { return []byte{0x00} }

// Encode is m as one ObjectPieces (§3), and the object type whose topic carries it.
func Encode(m wire.Message) (*pb.ObjectPieces, seacast.TypeID, error) {
	enc, err := wire.Encode(m)
	if err != nil {
		return nil, 0, err
	}
	switch m := m.(type) {
	case wire.Join:
		return &pb.ObjectPieces{ObjectID: noGroup(), PiecesMetadata: enc}, m.ObjectType, nil
	case wire.Graft:
		return &pb.ObjectPieces{ObjectID: noGroup(), PiecesMetadata: enc}, m.ObjectType, nil
	case wire.Prune:
		return &pb.ObjectPieces{ObjectID: noGroup(), PiecesMetadata: enc}, m.ObjectType, nil
	case wire.Have:
		return &pb.ObjectPieces{ObjectID: []byte(m.Group), PiecesMetadata: enc}, m.Group.Type(), nil
	case wire.Want:
		return &pb.ObjectPieces{ObjectID: []byte(m.Group), PiecesMetadata: enc}, m.Group.Type(), nil
	case wire.Chunk:
		return &pb.ObjectPieces{ObjectID: []byte(m.Group), PiecesMetadata: enc[:1], Pieces: enc[1:]},
			m.Group.Type(), nil
	}
	return nil, 0, fmt.Errorf("waggle: no ObjectPieces for %T", m)
}

// ErrMismatch is an ObjectPieces whose objectID, or whose type, is not its message's. It is a
// wire.ErrViolation.
var ErrMismatch = fmt.Errorf("%w: waggle: objectID or type not the message's", wire.ErrViolation)

// Decode is the message an ObjectPieces read on type t's topic carries (§3). It gives
// wire.ErrUnknownKind for a kind this version doesn't define, ErrMismatch where the objectID or
// the type is not the message's, and wire.ErrViolation for any other break of the rules, such as a
// message longer than a frame of the stream binding may be (wire.MaxFrameLen), whatever its kind.
func Decode(t seacast.TypeID, op *pb.ObjectPieces) (wire.Message, error) {
	return decodeWithin(t, op, wire.MaxFrameLen)
}

// decodeWithin is Decode with a message of at most maxLen bytes, metadata and pieces together.
func decodeWithin(t seacast.TypeID, op *pb.ObjectPieces, maxLen int) (wire.Message, error) {
	md := op.GetPiecesMetadata()
	if len(md) == 0 || len(md)+len(op.GetPieces()) > maxLen {
		return nil, wire.ErrViolation
	}
	k := wire.Kind(md[0])
	if wire.MaxBody(k) == 0 {
		return nil, wire.ErrUnknownKind // skipped whatever its shape, within the bound (§1.1)
	}
	var body []byte
	switch k {
	case wire.KindPayloadChunk, wire.KindCellChunk:
		if len(md) != 1 {
			return nil, wire.ErrViolation
		}
		body = op.GetPieces()
	default:
		if len(op.GetPieces()) != 0 {
			return nil, wire.ErrViolation
		}
		body = md[1:]
	}
	m, err := wire.DecodeBody(k, body)
	if err != nil {
		return nil, err
	}
	var id []byte
	var mt seacast.TypeID
	switch m := m.(type) {
	case wire.Join:
		id, mt = []byte{0x00}, m.ObjectType
	case wire.Graft:
		id, mt = []byte{0x00}, m.ObjectType
	case wire.Prune:
		id, mt = []byte{0x00}, m.ObjectType
	case wire.Have:
		id, mt = []byte(m.Group), m.Group.Type()
	case wire.Want:
		id, mt = []byte(m.Group), m.Group.Type()
	case wire.Chunk:
		id, mt = []byte(m.Group), m.Group.Type()
	default:
		return nil, ErrMismatch
	}
	if mt != t || !bytes.Equal(op.GetObjectID(), id) {
		return nil, ErrMismatch
	}
	return m, nil
}
