package kvstore

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestOxyBboltInterop(t *testing.T) {
	path := os.Getenv("OXY_KV_DB")
	if path == "" {
		t.Fatal("OXY_KV_DB required")
	}
	now := time.Unix(0, 1_000_000_000)
	store, err := OpenBoltStore(path, WithNowFunc(func() time.Time { return now }), WithSweepInterval(0))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()
	switch os.Getenv("OXY_KV_MODE") {
	case "seed":
		if ok, err := store.KVSet(ctx, "go-key", []byte("go-value"), KVSetOptions{}); err != nil || !ok {
			t.Fatalf("seed: %v %v", ok, err)
		}
		if ok, err := store.KVSet(ctx, "go-ttl", []byte("go-expiring"), KVSetOptions{PX: 1500 * time.Millisecond}); err != nil || !ok {
			t.Fatalf("TTL seed: %v %v", ok, err)
		}
	case "verify":
		now = time.Unix(0, 3_999_999_999)
		for key, want := range map[string]string{
			"go-key":   "rust-value",
			"rust-key": "rust-created",
			"go-ttl":   "rust-replaced",
			"rust-ttl": "rust-expiring",
		} {
			value, found, err := store.KVGet(ctx, key)
			if err != nil || !found || string(value) != want {
				t.Fatalf("%s = %q, found=%v err=%v", key, value, found, err)
			}
		}
		now = time.Unix(0, 4_000_000_000)
		if ok, err := store.KVSet(ctx, "rust-ttl", []byte("go-replaced"), KVSetOptions{NX: true, PX: 1500 * time.Millisecond}); err != nil || !ok {
			t.Fatalf("expired Rust TTL replacement: %v %v", ok, err)
		}
		value, found, err := store.KVGet(ctx, "rust-ttl")
		if err != nil || !found || string(value) != "go-replaced" {
			t.Fatalf("replacement = %q, found=%v err=%v", value, found, err)
		}
	default:
		t.Fatal("OXY_KV_MODE must be seed or verify")
	}
}
