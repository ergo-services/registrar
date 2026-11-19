package etcd

import (
	"context"
	"fmt"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	etcdcli "go.etcd.io/etcd/client/v3"
)

func TestIntegrationSeedRemovesOrphanedRoutes(t *testing.T) {
	endpoints := getTestEndpoints()
	if endpoints == nil {
		t.Skip("Skipping integration test - no ETCD_ENDPOINTS set")
	}

	const cluster = "orphaned-routes-cluster"
	pathApps := fmt.Sprintf(formatPathApps, cluster)
	pathNodes := fmt.Sprintf(formatPathNodes, cluster)

	cli, err := etcdcli.New(etcdcli.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("failed to connect to etcd: %v", err)
	}
	t.Cleanup(func() { cli.Close() })

	ctx := context.Background()
	wipe := func() error {
		_, err := cli.Delete(ctx, fmt.Sprintf(formatPathCluster, cluster), etcdcli.WithPrefix())
		return err
	}
	if err := wipe(); err != nil {
		t.Fatalf("failed to wipe the cluster: %v", err)
	}
	t.Cleanup(func() { wipe() })

	lease, err := cli.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("failed to grant a lease: %v", err)
	}
	route, err := encode(appRoute("planted@h", "app", 10))
	if err != nil {
		t.Fatalf("failed to encode the application route: %v", err)
	}
	nodeRoutes, err := encode([]gen.Route{{Host: "localhost", Port: 9002}})
	if err != nil {
		t.Fatalf("failed to encode the node routes: %v", err)
	}

	orphans := []string{
		pathApps + "app/gone@h",
		pathApps + "app/gone-old-format@h",
	}
	ownedByLive := []string{
		pathApps + "app/owner@h",
		pathApps + "app/broken@h",
	}
	leased := pathApps + "app/leased@h"
	withLease := etcdcli.WithLease(lease.ID)

	plant := []struct {
		key   string
		value string
		opts  []etcdcli.OpOption
	}{
		{orphans[0], route, nil},
		{orphans[1], "old format", nil},
		{pathNodes + "owner@h", nodeRoutes, []etcdcli.OpOption{withLease}},
		{ownedByLive[0], route, nil},
		{pathNodes + "broken@h", "undecodable", []etcdcli.OpOption{withLease}},
		{ownedByLive[1], route, nil},
		{leased, route, []etcdcli.OpOption{withLease}},
	}
	for _, p := range plant {
		if _, err := cli.Put(ctx, p.key, p.value, p.opts...); err != nil {
			t.Fatalf("failed to plant %s: %v", p.key, err)
		}
	}

	exists := func(key string) bool {
		resp, err := cli.Get(ctx, key)
		if err != nil {
			t.Fatalf("failed to read %s: %v", key, err)
		}
		return resp.Count > 0
	}

	registerNode(t, Options{Endpoints: endpoints, Cluster: cluster}, "observer@h")

	waitFor(t, 10*time.Second, func() bool {
		return exists(orphans[0]) == false && exists(orphans[1]) == false
	}, "orphaned routes were not removed")

	for _, key := range append(ownedByLive, leased) {
		if exists(key) == false {
			t.Errorf("%s was removed, it is not orphaned", key)
		}
	}

	if _, err := cli.Revoke(ctx, lease.ID); err != nil {
		t.Fatalf("failed to revoke the lease: %v", err)
	}

	registerNode(t, Options{Endpoints: endpoints, Cluster: cluster}, "latecomer@h")

	waitFor(t, 10*time.Second, func() bool {
		return exists(ownedByLive[0]) == false && exists(ownedByLive[1]) == false
	}, "routes left by nodes that are gone were not removed")
}
