package etcd

import (
	"context"
	"fmt"
	"testing"

	"ergo.services/ergo/gen"
	"go.etcd.io/etcd/api/v3/mvccpb"
	etcdcli "go.etcd.io/etcd/client/v3"
)

// fakeKV answers range requests; onGet runs while the request is in flight.
type fakeKV struct {
	etcdcli.KV
	kvs   []*mvccpb.KeyValue
	onGet func()
}

func (f *fakeKV) Get(_ context.Context, key string, opts ...etcdcli.OpOption) (*etcdcli.GetResponse, error) {
	if f.onGet != nil {
		f.onGet()
	}
	end := string(etcdcli.OpGet(key, opts...).RangeBytes())
	resp := &etcdcli.GetResponse{}
	for _, kv := range f.kvs {
		if k := string(kv.Key); k >= key && k < end {
			resp.Kvs = append(resp.Kvs, kv)
		}
	}
	resp.Count = int64(len(resp.Kvs))
	return resp, nil
}

func resolvedNodes(t *testing.T, c *client, app gen.Atom) map[gen.Atom]bool {
	t.Helper()

	routes, err := c.ResolveApplication(app)
	if err != nil {
		t.Fatalf("resolve %s: %v", app, err)
	}
	nodes := make(map[gen.Atom]bool)
	for _, route := range routes {
		nodes[route.Node] = true
	}
	return nodes
}

func TestResolveApplicationColdKeepsEveryRoute(t *testing.T) {
	c := newMirrorTestClient(t, "self@h")

	// etcd returns keys in name order, while nodes start in any order.
	kv := &fakeKV{}
	for i, rev := range []int64{40, 10, 30, 70, 20, 60, 50} {
		node := gen.Atom(fmt.Sprintf("n%d@h", i))
		kv.kvs = append(kv.kvs, appKeyEvent(t, c, "myapp", node, rev, true).Kv)
	}
	kv.kvs = append(kv.kvs, appKeyEvent(t, c, "myapp2", "other@h", 80, true).Kv)
	c.cli = &etcdcli.Client{KV: kv}

	for call := 1; call <= 2; call++ {
		nodes := resolvedNodes(t, c, "myapp")
		if len(nodes) != 7 || nodes["other@h"] {
			t.Fatalf("resolve %d: got %v, want n0..n6", call, nodes)
		}
	}
	if len(c.mirror.apps) != 0 {
		t.Fatal("a resolve before the seed wrote to the mirror")
	}
}

func TestResolveApplicationColdLeavesSeededMirrorAlone(t *testing.T) {
	c := newMirrorTestClient(t, "self@h")

	// gone@h leaves right after etcd answered, and the snapshot without it lands
	// before the answer is processed.
	c.cli = &etcdcli.Client{KV: &fakeKV{
		kvs: []*mvccpb.KeyValue{
			appKeyEvent(t, c, "myapp", "gone@h", 20, true).Kv,
		},
		onGet: func() { c.mirror.reconcile(nil, nil, nil, 90, c.graceTicks) },
	}}

	if nodes := resolvedNodes(t, c, "myapp"); nodes["gone@h"] == false {
		t.Fatalf("got %v, the route etcd answered with is lost", nodes)
	}
	if routes, err := c.ResolveApplication("myapp"); err != gen.ErrNoRoute {
		t.Fatalf("got %v, %v from the seeded mirror, want ErrNoRoute", routes, err)
	}
}

func TestResolveApplicationColdDoesNotHideLaterEvents(t *testing.T) {
	c := newMirrorTestClient(t, "self@h")
	c.cli = &etcdcli.Client{KV: &fakeKV{kvs: []*mvccpb.KeyValue{
		appKeyEvent(t, c, "myapp", "a@h", 100, true).Kv,
		appKeyEvent(t, c, "myapp", "b@h", 95, true).Kv,
		appKeyEvent(t, c, "myapp", "c@h", 10, true).Kv,
	}}}
	resolvedNodes(t, c, "myapp")

	// The snapshot is older than a@h and b@h, so the watch replays them.
	live := []gen.Route{{Host: "localhost", Port: 9001}}
	c.mirror.reconcile(
		map[gen.Atom][]gen.Route{"a@h": live, "b@h": live, "c@h": live},
		map[gen.Atom]map[gen.Atom]gen.ApplicationRoute{
			"myapp": {"c@h": {Node: "c@h", Name: "myapp", Weight: 1}},
		},
		nil,
		90,
		c.graceTicks,
	)
	c.applyWatchResponse(etcdcli.WatchResponse{Events: []*etcdcli.Event{
		appKeyEvent(t, c, "myapp", "b@h", 95, true),
		appKeyEvent(t, c, "myapp", "a@h", 100, true),
	}})

	if nodes := resolvedNodes(t, c, "myapp"); len(nodes) != 3 {
		t.Fatalf("got %v, want a@h, b@h and c@h", nodes)
	}
}
