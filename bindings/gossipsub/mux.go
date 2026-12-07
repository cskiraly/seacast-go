package gossipsub

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// Mux runs several drivers under one router's hooks, since pubsub.WithRouterHooks takes one set.
// An application that runs a node per fork digest adds each digest's driver when it joins that
// digest's topics, and removes it when it leaves them.
//
// The mux claims the topics its claim function accepts, from the router's start, so that a driver
// added later finds its topics claimed (RouterHooks.Claims must not change its answer). A message
// or an offer on a claimed topic that no driver runs is dropped, as on a topic the node doesn't
// run. What a topic names goes to its driver: messages, offers, subscriptions and the mesh's
// changes. What names no topic goes to every driver: the peers' streams, the asks and holdings,
// the RPC's marks and the heartbeat. An ask or a holding of a group a driver doesn't run is
// nothing to its node.
type Mux struct {
	claim    func(topic string) bool
	attached chan struct{}
	h        *pubsub.HookHandle
	// mu orders the adds and removals made before the router starts with each other and with
	// Attach.
	mu sync.Mutex

	// The loop's, once attached; before, Add's.
	drivers []*Driver
	topics  map[string]*Driver
}

var _ pubsub.RouterHooks = (*Mux)(nil)

// Errors of the mux's calls.
var (
	// ErrTopicNotClaimed is a driver with a topic the mux doesn't claim.
	ErrTopicNotClaimed = errors.New("gossipsub: a driver's topic is not one the mux claims")
	// ErrTopicTaken is a driver with a topic another driver of the mux runs.
	ErrTopicTaken = errors.New("gossipsub: a driver's topic is another driver's")
	// ErrDriverReused is a driver this mux or another runs already, or one a router has attached
	// before: a driver serves one mux and one router. One removed before its router started may
	// be added again, to any mux; one removed after doesn't come back.
	ErrDriverReused = errors.New("gossipsub: a driver a mux runs, or one attached before")
)

// NewMux makes a mux that claims the topics claim accepts. claim must give the same answer for a
// topic each time.
func NewMux(claim func(topic string) bool) *Mux {
	return &Mux{claim: claim, attached: make(chan struct{}), topics: map[string]*Driver{}}
}

// Add runs d under the mux, from any goroutine but the router's loop. Before the router attaches
// the mux, d waits and is attached with it. After, Add attaches d on the loop and tells it what the
// router already holds: the peers whose stream is up, their subscriptions to d's topics, and those
// topics' meshes. It returns once d runs. Each of d's topics must be one the mux claims and no
// other driver's, and d must be neither one a mux runs nor one a router has attached before
// (ErrDriverReused).
//
// Before the router starts, Add doesn't read ctx. After, if ctx ends first, Add returns its error,
// and the loop removes d if this add went through, and nothing else. The add may have attached d
// and told it the router's state by then, and an attached driver can't be added again. If the add
// is done as ctx ends, Add returns either result: d runs if it returns nil, and else is removed.
// If the router stops first, Add returns ErrStopped, whether the add went through or not, and the
// removal queued at ctx's end may never run: d then runs no longer than the router.
func (m *Mux) Add(ctx context.Context, d *Driver) error {
	for topic := range d.types {
		if !m.claim(topic) {
			return fmt.Errorf("%w: %q", ErrTopicNotClaimed, topic)
		}
	}
	m.mu.Lock()
	select {
	case <-m.attached:
		m.mu.Unlock()
	default:
		// Not attached yet: the router hasn't started, and mu keeps the loop out until Attach.
		defer m.mu.Unlock()
		return m.add(d, false)
	}
	errc := make(chan error, 1)
	added := false // the loop's: whether this add went through
	m.h.Do(func() {
		err := m.add(d, true)
		added = err == nil
		errc <- err
	})
	select {
	case err := <-errc:
		return err
	case <-m.h.Done():
		return ErrStopped
	case <-ctx.Done():
		// The loop may still add d: a removal queued after the add undoes it, if it went through.
		m.h.Do(func() {
			if added {
				m.remove(d)
			}
		})
		return ctx.Err()
	}
}

// add registers d and, where the router runs, attaches it and replays the router's state. It
// refuses d before it changes anything; the last check takes d for this mux (Driver.owner), so that
// no other mux can.
func (m *Mux) add(d *Driver, running bool) error {
	select {
	case <-d.attached:
		return ErrDriverReused
	default:
	}
	if slices.Contains(m.drivers, d) {
		return ErrDriverReused
	}
	for topic := range d.types {
		if m.topics[topic] != nil {
			return fmt.Errorf("%w: %q", ErrTopicTaken, topic)
		}
	}
	if !d.owner.CompareAndSwap(nil, m) {
		return ErrDriverReused // another mux's
	}
	m.drivers = append(m.drivers, d)
	for topic := range d.types {
		m.topics[topic] = d
	}
	d.removed = false // a driver never attached, removed and added again
	if !running {
		return nil
	}
	d.attach(m.h)
	up := m.h.Up()
	peers := make([]peer.ID, 0, len(up))
	for p := range up {
		peers = append(peers, p)
	}
	slices.Sort(peers)
	for _, p := range peers {
		d.PeerUp(p, up[p])
	}
	topics := make([]string, 0, len(d.types))
	for topic := range d.types {
		topics = append(topics, topic)
	}
	slices.Sort(topics)
	for _, topic := range topics {
		for _, p := range m.h.Peers(topic) {
			if _, ok := up[p]; ok {
				d.Subscribed(p, topic, true)
			}
		}
	}
	for _, topic := range topics {
		for _, p := range m.h.Mesh(topic) {
			d.Grafted(p, topic, pubsub.GraftJoined)
		}
	}
	return nil
}

// Remove stops the mux's dispatch to d, from any goroutine but the router's loop: d's links go
// down, as at each peer's PeerDown, and d hears nothing more from the router. Its topics stay
// claimed by the mux. A decode d's node started before is dropped when its result comes back.
// A d that a router has attached can't be added again (ErrDriverReused); one removed before the
// router started can, to this mux or another.
func (m *Mux) Remove(ctx context.Context, d *Driver) error {
	m.mu.Lock()
	select {
	case <-m.attached:
		m.mu.Unlock()
	default:
		defer m.mu.Unlock()
		m.remove(d)
		return nil
	}
	done := make(chan struct{})
	m.h.Do(func() { m.remove(d); close(done) })
	select {
	case <-done:
		return nil
	case <-m.h.Done():
		return ErrStopped
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Mux) remove(d *Driver) {
	if !slices.Contains(m.drivers, d) {
		return
	}
	peers := make([]peer.ID, 0, len(d.links))
	for p := range d.links {
		peers = append(peers, p)
	}
	slices.Sort(peers)
	for _, p := range peers {
		d.PeerDown(p)
	}
	m.drivers = slices.DeleteFunc(m.drivers, func(x *Driver) bool { return x == d })
	for topic, x := range m.topics {
		if x == d {
			delete(m.topics, topic)
		}
	}
	d.removed = true
	select {
	case <-d.attached:
	default:
		d.owner.Store(nil) // never attached: any mux may add it again
	}
}

// Attach attaches the drivers added so far.
func (m *Mux) Attach(h *pubsub.HookHandle) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.h = h
	for _, d := range m.drivers {
		d.attach(h)
	}
	close(m.attached)
}

// Claims reports whether the mux's claim accepts topic.
func (m *Mux) Claims(topic string) bool { return m.claim(topic) }

// Message goes to the driver of the message's topic.
func (m *Mux) Message(from peer.ID, msg *pb.Message) {
	if d := m.topics[msg.GetTopic()]; d != nil {
		d.Message(from, msg)
	}
}

// Offers hands each driver the IHAVEs on its topics and returns those on topics the mux doesn't
// claim.
func (m *Mux) Offers(from peer.ID, ihave []*pb.ControlIHave) []*pb.ControlIHave {
	var rest []*pb.ControlIHave
	var byDriver map[*Driver][]*pb.ControlIHave
	for _, e := range ihave {
		topic := e.GetTopicID()
		if !m.claim(topic) {
			rest = append(rest, e)
			continue
		}
		d := m.topics[topic]
		if d == nil {
			continue
		}
		if byDriver == nil {
			byDriver = map[*Driver][]*pb.ControlIHave{}
		}
		byDriver[d] = append(byDriver[d], e)
	}
	for _, d := range m.drivers {
		if es := byDriver[d]; len(es) > 0 {
			d.Offers(from, es)
		}
	}
	return rest
}

// Asks hands every driver the IWANTs and returns what the first leaves to gossipsub: a driver
// takes the entries that are SEACAST's whatever its node runs, so each leaves the same. Each driver
// but the first takes a copy, since a driver may reuse the entries it is given.
func (m *Mux) Asks(from peer.ID, iwant []*pb.ControlIWant) []*pb.ControlIWant {
	if len(m.drivers) == 0 {
		return iwant
	}
	copies := make([][]*pb.ControlIWant, len(m.drivers)-1)
	for i := range copies {
		copies[i] = cloneIWant(iwant)
	}
	rest := m.drivers[0].Asks(from, iwant)
	for i, d := range m.drivers[1:] {
		d.Asks(from, copies[i])
	}
	return rest
}

// Holdings hands every driver the IDONTWANTs, as Asks does the IWANTs.
func (m *Mux) Holdings(from peer.ID, idontwant []*pb.ControlIDontWant) []*pb.ControlIDontWant {
	if len(m.drivers) == 0 {
		return idontwant
	}
	copies := make([][]*pb.ControlIDontWant, len(m.drivers)-1)
	for i := range copies {
		copies[i] = cloneIDontWant(idontwant)
	}
	rest := m.drivers[0].Holdings(from, idontwant)
	for i, d := range m.drivers[1:] {
		d.Holdings(from, copies[i])
	}
	return rest
}

func cloneIWant(es []*pb.ControlIWant) []*pb.ControlIWant {
	out := make([]*pb.ControlIWant, len(es))
	for i, e := range es {
		out[i] = &pb.ControlIWant{MessageIDs: slices.Clone(e.GetMessageIDs())}
	}
	return out
}

func cloneIDontWant(es []*pb.ControlIDontWant) []*pb.ControlIDontWant {
	out := make([]*pb.ControlIDontWant, len(es))
	for i, e := range es {
		out[i] = &pb.ControlIDontWant{MessageIDs: slices.Clone(e.GetMessageIDs())}
	}
	return out
}

// EndAsks goes to every driver.
func (m *Mux) EndAsks(from peer.ID) {
	for _, d := range m.drivers {
		d.EndAsks(from)
	}
}

// EndRPC goes to every driver.
func (m *Mux) EndRPC(from peer.ID) {
	for _, d := range m.drivers {
		d.EndRPC(from)
	}
}

// PeerUp goes to every driver.
func (m *Mux) PeerUp(p peer.ID, proto protocol.ID) {
	for _, d := range m.drivers {
		d.PeerUp(p, proto)
	}
}

// PeerDown goes to every driver.
func (m *Mux) PeerDown(p peer.ID) {
	for _, d := range m.drivers {
		d.PeerDown(p)
	}
}

// Heartbeat goes to every driver.
func (m *Mux) Heartbeat() {
	for _, d := range m.drivers {
		d.Heartbeat()
	}
}

// Subscribed goes to the driver of its topic.
func (m *Mux) Subscribed(p peer.ID, topic string, on bool) {
	if d := m.topics[topic]; d != nil {
		d.Subscribed(p, topic, on)
	}
}

// Grafted goes to the driver of its topic.
func (m *Mux) Grafted(p peer.ID, topic string, cause pubsub.GraftCause) {
	if d := m.topics[topic]; d != nil {
		d.Grafted(p, topic, cause)
	}
}

// Pruned goes to the driver of its topic.
func (m *Mux) Pruned(p peer.ID, topic string) {
	if d := m.topics[topic]; d != nil {
		d.Pruned(p, topic)
	}
}
