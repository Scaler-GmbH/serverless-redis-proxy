package discovery

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPersistedSeedsSurviveStaticReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "topology.json")
	if err := SaveSeeds(path, []string{"10.0.0.3:6379", "10.0.0.2:6379"}); err != nil {
		t.Fatal(err)
	}
	seeds, err := LoadSeeds(context.Background(), Config{
		Static:    "10.0.0.1:6379,10.0.0.2:6379",
		StateFile: path,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"10.0.0.1:6379", "10.0.0.2:6379", "10.0.0.3:6379"}
	if !reflect.DeepEqual(seeds, want) {
		t.Fatalf("got %v want %v", seeds, want)
	}
}
