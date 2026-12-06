package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

func TestSessionRecordRunnerJoinsAndCancels(t *testing.T) {
	t.Setenv("IDKBOT_PEER_EXTRA_WORKERS_GLOBAL", "8")
	const count = 1024
	seen := make([]atomic.Int32, count)
	if err := runSessionRecordWork(context.Background(), count, 4, func(i int) { seen[i].Add(1) }); err != nil {
		t.Fatal(err)
	}
	for i := range seen {
		if seen[i].Load() != 1 {
			t.Fatalf("index %d processed %d times", i, seen[i].Load())
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var active atomic.Int32
	err := runSessionRecordWork(ctx, count, 4, func(i int) { active.Add(1); defer active.Add(-1); cancel() })
	if !errors.Is(err, context.Canceled) || active.Load() != 0 {
		t.Fatalf("cancel err=%v active=%d", err, active.Load())
	}
	if used, _ := PeerExtraWorkersStats(); used != 0 {
		t.Fatalf("leaked extra workers: %d", used)
	}
}

func sessionRecordFixture(t testing.TB, n int) (*Client, []types.JID, []string) {
	t.Helper()
	cli, members := skdmTestGroup(t, n)
	var devices []types.JID
	var addresses []string
	for _, member := range members {
		for _, device := range cli.userDevicesCache[member].devices {
			devices = append(devices, device)
			addresses = append(addresses, device.SignalAddress().String())
		}
	}
	return cli, devices, addresses
}

func recordRunner4(ctx context.Context, n int, work func(int)) error {
	return runSessionRecordWork(ctx, n, 4, work)
}

func processSessionRecords(ctx context.Context, cli *Client, devices []types.JID, addresses []string, run store.SessionRecordRunner) error {
	_, cached, err := cli.Store.WithCachedSessionsRunner(ctx, addresses, run)
	if err != nil {
		return err
	}
	for _, device := range devices {
		addr := device.SignalAddress()
		rec, err := cli.Store.LoadSession(cached, addr)
		if err != nil {
			return err
		}
		if err = cli.Store.StoreSession(cached, addr, rec); err != nil {
			return err
		}
	}
	return cli.Store.PutOutgoingSessionsRunner(cached, nil, run)
}

func TestSessionRecordRunnerSignalEquivalence(t *testing.T) {
	cli, devices, addresses := sessionRecordFixture(t, 128)
	backend := cli.Store.Sessions.(*skdmTestStore)
	ctx := context.Background()
	if err := processSessionRecords(ctx, cli, devices, addresses, nil); err != nil {
		t.Fatal(err)
	}
	expected := make(map[string][]byte, len(backend.records))
	for k, v := range backend.records {
		expected[k] = bytes.Clone(v)
	}
	if err := processSessionRecords(ctx, cli, devices, addresses, recordRunner4); err != nil {
		t.Fatal(err)
	}
	for k, v := range expected {
		if !bytes.Equal(v, backend.records[k]) {
			t.Fatalf("record changed: %s", k)
		}
	}
	// A cancelled preparation must not persist dirty records.
	_, cached, err := cli.Store.WithCachedSessionsRunner(ctx, addresses, recordRunner4)
	if err != nil {
		t.Fatal(err)
	}
	for _, device := range devices {
		addr := device.SignalAddress()
		r, err := cli.Store.LoadSession(cached, addr)
		if err != nil {
			t.Fatal(err)
		}
		if err = cli.Store.StoreSession(cached, addr, r); err != nil {
			t.Fatal(err)
		}
	}
	cancelled := func(context.Context, int, func(int)) error { return context.Canceled }
	if err = cli.Store.PutOutgoingSessionsRunner(cached, nil, cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation: %v", err)
	}
	for k, v := range expected {
		if !bytes.Equal(v, backend.records[k]) {
			t.Fatalf("cancelled record changed: %s", k)
		}
	}
}

func BenchmarkSessionRecordRunnerSignal(b *testing.B) {
	cli, devices, addresses := sessionRecordFixture(b, 1000)
	for _, tc := range []struct {
		name string
		run  store.SessionRecordRunner
	}{{"serial", nil}, {"parallel", recordRunner4}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if err := processSessionRecords(context.Background(), cli, devices, addresses, tc.run); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
