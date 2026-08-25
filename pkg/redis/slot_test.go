package redis

import (
	"context"
	"errors"
	"io"
	"net/http"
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

func TestClusterDatabaseCollapse(t *testing.T) {
	collapsing := &ConnectionPool{mode: ModeCluster, collapseDatabases: true}
	effective, collapsed, prefix, rejection := collapsing.resolveDatabase(7)
	if effective != 0 || !collapsed || prefix != "" || rejection != nil {
		t.Fatalf("enabled collapse = (%d, %t, %q, %v), want (0, true, \"\", nil)", effective, collapsed, prefix, rejection)
	}

	strict := &ConnectionPool{mode: ModeCluster, collapseDatabases: false}
	effective, collapsed, prefix, rejection = strict.resolveDatabase(7)
	if effective != 7 || collapsed || prefix != "" || rejection == nil || rejection.Status != http.StatusBadRequest {
		t.Fatalf("disabled collapse = (%d, %t, %q, %#v), want database 7 rejected with HTTP 400", effective, collapsed, prefix, rejection)
	}
	if result := collapsing.executeCommand(context.Background(), "SELECT", 0, "", "7"); !result.Success {
		t.Fatalf("SELECT should be a no-op when collapse is enabled: %#v", result)
	}
	if result := collapsing.executeCommand(context.Background(), "SELECT", 0, "", "invalid"); result.Status != http.StatusBadRequest {
		t.Fatalf("invalid SELECT should return HTTP 400: %#v", result)
	}
	if result := strict.executeCommand(context.Background(), "SELECT", 0, "", "7"); result.Status != http.StatusForbidden {
		t.Fatalf("SELECT should remain forbidden when collapse is disabled: %#v", result)
	}

	standalone := &ConnectionPool{mode: ModeStandalone, collapseDatabases: true}
	effective, collapsed, prefix, rejection = standalone.resolveDatabase(7)
	if effective != 7 || collapsed || prefix != "" || rejection != nil {
		t.Fatalf("standalone resolution = (%d, %t, %q, %v), want (7, false, \"\", nil)", effective, collapsed, prefix, rejection)
	}
}

func TestEnvBoolRejectsInvalidValues(t *testing.T) {
	t.Setenv("CLUSTER_COLLAPSE_DATABASES", "sometimes")
	if _, err := envBool("CLUSTER_COLLAPSE_DATABASES", true); err == nil {
		t.Fatal("expected invalid CLUSTER_COLLAPSE_DATABASES to fail")
	}
}
