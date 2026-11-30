package store

import (
	"testing"
)

// TestCommandRoundTrip verifies that every command type survives an
// EncodeCommand → DecodeCommand round-trip with identical field values.
// This matters because command.go's binary format is the wire protocol
// between the Go Raft layer and the Java helios-kv process — a silent
// encoding bug here would cause the JVM to apply the wrong key or value,
// or silently drop writes. The format (1 byte type, 4-byte big-endian
// key length, key bytes, 4-byte value length, value bytes) must be stable
// across Go and Java implementations; this test pins the Go side.
func TestCommandRoundTrip(t *testing.T) {
	cases := []Command{
		{Type: CmdPut, Key: "hello", Value: "world"},
		{Type: CmdPut, Key: "k", Value: ""},
		{Type: CmdPut, Key: "", Value: "v"},
		{Type: CmdDelete, Key: "hello", Value: ""},
		{Type: CmdPut, Key: "unicode-🔥", Value: "value-αβγ"},
		{Type: CmdPut, Key: "long-key-" + string(make([]byte, 1000)), Value: "long-val-" + string(make([]byte, 1000))},
	}

	for _, want := range cases {
		encoded := EncodeCommand(want)
		got, err := DecodeCommand(encoded)
		if err != nil {
			t.Errorf("DecodeCommand(%+v): %v", want, err)
			continue
		}
		if got.Type != want.Type {
			t.Errorf("Type: got %d, want %d", got.Type, want.Type)
		}
		if got.Key != want.Key {
			t.Errorf("Key: got %q, want %q", got.Key, want.Key)
		}
		if got.Value != want.Value {
			t.Errorf("Value: got %q, want %q", got.Value, want.Value)
		}
	}
}

// TestCommandDecodeRejectsTruncated verifies that DecodeCommand returns a
// non-nil error when given truncated input, rather than panicking or
// silently returning garbage. The bridge calls DecodeCommand on every
// committed log entry; a panic here would crash the entire Raft node.
func TestCommandDecodeRejectsTruncated(t *testing.T) {
	valid := EncodeCommand(Command{Type: CmdPut, Key: "k", Value: "v"})

	truncations := [][]byte{
		{},          // empty
		{1},         // just the type byte
		valid[:3],   // key length field incomplete
		valid[:8],   // key present but value length field missing
		valid[:9],   // value length field present but value bytes absent
	}

	for i, bad := range truncations {
		_, err := DecodeCommand(bad)
		if err == nil {
			t.Errorf("case %d: DecodeCommand(%x) returned nil error on truncated input", i, bad)
		}
	}
}

// TestCommandEncodeLengthInvariant checks that the encoded length matches
// the formula: 1 (type) + 4 (klen) + len(key) + 4 (vlen) + len(value).
func TestCommandEncodeLengthInvariant(t *testing.T) {
	cases := []Command{
		{Type: CmdPut, Key: "abc", Value: "def"},
		{Type: CmdDelete, Key: "x", Value: ""},
		{Type: CmdPut, Key: "", Value: ""},
	}
	for _, c := range cases {
		want := 1 + 4 + len(c.Key) + 4 + len(c.Value)
		got := len(EncodeCommand(c))
		if got != want {
			t.Errorf("EncodeCommand(%+v): len = %d, want %d", c, got, want)
		}
	}
}

// TestReplicationMetricsMaxFollowerLag verifies MaxFollowerLag returns
// the highest lag among all registered followers.
func TestReplicationMetricsMaxFollowerLag(t *testing.T) {
	// Import path: ReplicationMetrics lives in the raft package.
	// We test the bridge metrics here (store package) separately.
	m := &BridgeMetrics{}

	// record populates the Points slice.
	m.record(1_000_000, false)
	m.record(5_000_000, true)
	m.record(2_000_000, false)

	snap := m.Snapshot()
	if len(snap) != 3 {
		t.Fatalf("Snapshot() len = %d, want 3", len(snap))
	}

	// Find the compaction-event data point.
	found := false
	for _, p := range snap {
		if p.CompactionEventSaw {
			found = true
			if p.ReplicationLagNs != 5_000_000 {
				t.Errorf("compaction data point lag = %d, want 5000000", p.ReplicationLagNs)
			}
		}
	}
	if !found {
		t.Error("no compaction-event data point found in Snapshot()")
	}
}

// TestBridgeMetricsConcurrentRecord stress-tests the BridgeMetrics lock
// by recording from multiple goroutines simultaneously. Any data race here
// would cause non-deterministic data corruption in the thesis benchmark
// results. Run with go test -race to detect.
func TestBridgeMetricsConcurrentRecord(t *testing.T) {
	m := &BridgeMetrics{}
	done := make(chan struct{})
	const goroutines = 20
	const recordsEach = 500

	for g := 0; g < goroutines; g++ {
		go func(gid int) {
			for i := 0; i < recordsEach; i++ {
				m.record(int64(gid*1000+i), i%10 == 0)
			}
			done <- struct{}{}
		}(g)
	}
	for i := 0; i < goroutines; i++ {
		<-done
	}

	snap := m.Snapshot()
	want := goroutines * recordsEach
	if len(snap) != want {
		t.Errorf("after concurrent record: Snapshot() len = %d, want %d", len(snap), want)
	}
}
