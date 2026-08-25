package redis

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"testing"
)

func TestResolveDatabasePrefix(t *testing.T) {
	prefixing := &ConnectionPool{mode: ModeCluster, collapseDatabases: true, prefixDatabases: true}

	effective, collapsed, prefix, rejection := prefixing.resolveDatabase(4)
	if effective != 0 || collapsed || prefix != "db4:" || rejection != nil {
		t.Fatalf("prefix resolution = (%d, %t, %q, %v), want (0, false, \"db4:\", nil)", effective, collapsed, prefix, rejection)
	}

	effective, collapsed, prefix, rejection = prefixing.resolveDatabase(0)
	if effective != 0 || collapsed || prefix != "" || rejection != nil {
		t.Fatalf("database 0 must stay unprefixed: (%d, %t, %q, %v)", effective, collapsed, prefix, rejection)
	}

	if prefixing.CollapseDatabases() {
		t.Fatal("prefixing must supersede collapsing")
	}
	if !prefixing.PrefixDatabases() {
		t.Fatal("PrefixDatabases should report true in cluster prefix mode")
	}

	// Prefixing works even when collapse is explicitly disabled.
	strictPrefixing := &ConnectionPool{mode: ModeCluster, collapseDatabases: false, prefixDatabases: true}
	effective, _, prefix, rejection = strictPrefixing.resolveDatabase(7)
	if effective != 0 || prefix != "db7:" || rejection != nil {
		t.Fatalf("prefixing with collapse off = (%d, %q, %v), want (0, \"db7:\", nil)", effective, prefix, rejection)
	}

	standalone := &ConnectionPool{mode: ModeStandalone, prefixDatabases: true}
	if standalone.PrefixDatabases() {
		t.Fatal("prefixing must be inert outside cluster mode")
	}
	effective, collapsed, prefix, rejection = standalone.resolveDatabase(4)
	if effective != 4 || collapsed || prefix != "" || rejection != nil {
		t.Fatalf("standalone resolution = (%d, %t, %q, %v), want (4, false, \"\", nil)", effective, collapsed, prefix, rejection)
	}
}

func TestDatabasePrefix(t *testing.T) {
	if got := databasePrefix(0); got != "" {
		t.Fatalf("databasePrefix(0) = %q, want empty", got)
	}
	if got := databasePrefix(4); got != "db4:" {
		t.Fatalf("databasePrefix(4) = %q, want db4:", got)
	}
	if got := databasePrefix(12); got != "db12:" {
		t.Fatalf("databasePrefix(12) = %q, want db12:", got)
	}
}

func TestPrefixSelectNoOp(t *testing.T) {
	prefixing := &ConnectionPool{mode: ModeCluster, collapseDatabases: false, prefixDatabases: true}
	if result := prefixing.executeCommand(context.Background(), "SELECT", 0, "", "4"); !result.Success {
		t.Fatalf("SELECT should be a no-op in prefix mode: %#v", result)
	}
}

func TestPrefixCommandArgs(t *testing.T) {
	tests := []struct {
		command string
		args    []interface{}
		want    []interface{}
	}{
		{"get", args("key"), args("db4:key")},
		{"set", args("key", "value"), args("db4:key", "value")},
		{"incrby", args("counter", 5), args("db4:counter", 5)},
		{"mget", args("a", "b"), args("db4:a", "db4:b")},
		{"del", args("a", "b", "c"), args("db4:a", "db4:b", "db4:c")},
		{"mset", args("a", "1", "b", "2"), args("db4:a", "1", "db4:b", "2")},
		{"rename", args("old", "new"), args("db4:old", "db4:new")},
		{"copy", args("src", "dst", "REPLACE"), args("db4:src", "db4:dst", "REPLACE")},
		{"smove", args("src", "dst", "member"), args("db4:src", "db4:dst", "member")},
		{"sinterstore", args("dest", "s1", "s2"), args("db4:dest", "db4:s1", "db4:s2")},
		{"pfmerge", args("dest", "h1", "h2"), args("db4:dest", "db4:h1", "db4:h2")},
		{"zunionstore", args("dest", "2", "z1", "z2", "WEIGHTS", "1", "2"),
			args("db4:dest", "2", "db4:z1", "db4:z2", "WEIGHTS", "1", "2")},
		{"zdiff", args("2", "z1", "z2", "WITHSCORES"), args("2", "db4:z1", "db4:z2", "WITHSCORES")},
		{"lmpop", args("2", "l1", "l2", "LEFT"), args("2", "db4:l1", "db4:l2", "LEFT")},
		{"xread", args("COUNT", "5", "STREAMS", "s1", "s2", "0", "0"),
			args("COUNT", "5", "STREAMS", "db4:s1", "db4:s2", "0", "0")},
		// Keyless and specially handled commands pass through untouched.
		{"ping", args("hello"), args("hello")},
		{"select", args("4"), args("4")},
		{"scan", args("0", "MATCH", "*"), args("0", "MATCH", "*")},
		{"evalsha", args("abc", "1", "key"), args("abc", "1", "key")},
		{"spublish", args("channel", "message"), args("channel", "message")},
		{"info", args("server"), args("server")},
		{"object", args("ENCODING", "key"), args("ENCODING", "key")},
	}
	for _, test := range tests {
		got, err := prefixCommandArgs(test.command, test.args, "db4:")
		if err != nil {
			t.Errorf("prefixCommandArgs(%s, %v) unexpected error: %v", test.command, test.args, err)
			continue
		}
		if !reflect.DeepEqual(got, test.want) {
			t.Errorf("prefixCommandArgs(%s, %v) = %v, want %v", test.command, test.args, got, test.want)
		}
	}
}

func TestPrefixCommandArgsErrors(t *testing.T) {
	invalid := []struct {
		command string
		args    []interface{}
	}{
		{"mset", args("a", "1", "b")},
		{"rename", args("only")},
		{"zunionstore", args("dest", "nope", "z1")},
		{"zunionstore", args("dest", "3", "z1")},
		{"zdiff", args("0")},
		{"xread", args("COUNT", "5", "s1", "0")},
		{"xread", args("STREAMS", "s1")},
	}
	for _, test := range invalid {
		if _, err := prefixCommandArgs(test.command, test.args, "db4:"); err == nil {
			t.Errorf("prefixCommandArgs(%s, %v) should fail", test.command, test.args)
		}
	}
}

func TestPrefixCommandArgsNoPrefix(t *testing.T) {
	original := args("key", "value")
	got, err := prefixCommandArgs("set", original, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !reflect.DeepEqual(got, original) {
		t.Fatalf("empty prefix must not rewrite args: got %v", got)
	}
}

func TestPrefixCommandArgsDoesNotMutateInput(t *testing.T) {
	original := args("key", "value")
	if _, err := prefixCommandArgs("set", original, "db4:"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if fmt.Sprint(original[0]) != "key" {
		t.Fatalf("input args were mutated: %v", original)
	}
}

func TestHasDatabasePrefix(t *testing.T) {
	tests := []struct {
		key  string
		want bool
	}{
		{"db4:foo", true},
		{"db12:bar", true},
		{"db0:", true},
		{"db:foo", false},
		{"db4", false},
		{"database:foo", false},
		{"foo", false},
		{"", false},
		{"xdb4:foo", false},
	}
	for _, test := range tests {
		if got := hasDatabasePrefix(test.key); got != test.want {
			t.Errorf("hasDatabasePrefix(%q) = %t, want %t", test.key, got, test.want)
		}
	}
}

func TestEnvBoolRejectsInvalidPrefixValue(t *testing.T) {
	t.Setenv("CLUSTER_PREFIX_DATABASES", "sometimes")
	if _, err := envBool("CLUSTER_PREFIX_DATABASES", false); err == nil {
		t.Fatal("expected invalid CLUSTER_PREFIX_DATABASES to fail")
	}
}

func TestExecuteCommandRejectsPrefixedFailure(t *testing.T) {
	prefixing := &ConnectionPool{mode: ModeCluster, prefixDatabases: true}
	result := prefixing.executeCommand(context.Background(), "mset", 0, "db4:", "a", "1", "b")
	if result.Success || result.Status != http.StatusBadRequest {
		t.Fatalf("invalid MSET should fail rewriting with HTTP 400: %#v", result)
	}
}

func args(values ...interface{}) []interface{} { return values }
