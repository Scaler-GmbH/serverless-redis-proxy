package redis

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

func TestKeySlotHashTags(t *testing.T) {
	tests := []struct {
		left, right string
		same        bool
	}{
		{"{user}:a", "{user}:b", true},
		{"foo{}bar", "foo{}bar", true},
		{"{{nested}", "{nested}", false},
		{"{first}{second}", "{first}:x", true},
		{"binary\x00{tag}\xff", "{tag}", true},
	}
	for _, test := range tests {
		got := KeySlot(test.left) == KeySlot(test.right)
		if got != test.same {
			t.Fatalf("KeySlot(%q) == KeySlot(%q): got %v want %v", test.left, test.right, got, test.same)
		}
	}
}

func TestUniqueSlotRejectsCrossSlot(t *testing.T) {
	if _, err := uniqueSlot([]string{"{a}:1", "{b}:1"}); err == nil {
		t.Fatal("expected CROSSSLOT error")
	}
	if _, err := uniqueSlot([]string{"{a}:1", "{a}:2"}); err != nil {
		t.Fatalf("same hashtag rejected: %v", err)
	}
}

func TestDragonflyErrorClassification(t *testing.T) {
	tests := []struct {
		err  error
		want errorClass
	}{
		{errors.New("MOVED 42 10.0.0.2:6379"), errorRedirect},
		{errors.New("READONLY You can't write against a read only replica."), errorRoleChanged},
		{errors.New("LOADING Dragonfly is loading the dataset in memory"), errorLoading},
		{errors.New("ERR Cluster is not yet configured"), errorLoading},
		{errors.New("CROSSSLOT Keys in request don't hash to the same slot"), errorFatal},
		{io.ErrUnexpectedEOF, errorUnknown},
	}
	for _, test := range tests {
		if got := classifyError(test.err); got != test.want {
			t.Errorf("classifyError(%q)=%v want %v", test.err, got, test.want)
		}
	}
}

func TestParseMoved(t *testing.T) {
	slot, addr, err := parseMoved(errors.New("MOVED 42 10.0.0.2:6379"))
	if err != nil || slot != 42 || addr != "10.0.0.2:6379" {
		t.Fatalf("unexpected MOVED parse: slot=%d addr=%q err=%v", slot, addr, err)
	}
	for _, message := range []string{"ASK 42 host:1", "MOVED nope host:1", "MOVED 20000 host:1", "MOVED 1"} {
		if _, _, err := parseMoved(errors.New(message)); err == nil {
			t.Fatalf("accepted invalid MOVED reply %q", message)
		}
	}
}

func TestCommandSafetyPolicy(t *testing.T) {
	if !IsIdempotent("SET") || IsIdempotent("INCR") {
		t.Fatal("idempotency classification is unsafe")
	}
	if IsCommandAllowed("DFLYCLUSTER", []interface{}{"CONFIG"}) {
		t.Fatal("DFLYCLUSTER must never be client-accessible")
	}
	if IsCommandAllowed("XREAD", []interface{}{"BLOCK", "1000", "STREAMS", "x", "0"}) {
		t.Fatal("blocking XREAD must be denied")
	}
}

func TestAcquireBackpressure(t *testing.T) {
	pool := &ConnectionPool{inflight: make(chan struct{}, 1), queue: make(chan struct{}, 1), queueTimeout: time.Millisecond}
	if !pool.Acquire(context.Background()) {
		t.Fatal("first request should acquire")
	}
	if pool.Acquire(context.Background()) {
		t.Fatal("second request should be shed")
	}
	pool.Release()
}
