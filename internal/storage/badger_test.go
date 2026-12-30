package storage

import (
	"bytes"
	"path/filepath"
	"testing"
)

func TestBadgerRaftPersistenceAndReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "badger")
	s, err := OpenBadger(dir)
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}

	state := []byte("term=3;votedFor=1")
	snap := []byte("snapshot-bytes-v1")
	if err := s.SaveStateAndSnapshot(state, snap); err != nil {
		t.Fatalf("save state and snapshot: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	s2, err := OpenBadger(dir)
	if err != nil {
		t.Fatalf("reopen badger: %v", err)
	}
	defer s2.Close()

	gotState, err := s2.ReadRaftState()
	if err != nil || !bytes.Equal(gotState, state) {
		t.Fatalf("state mismatch: got %q err %v", gotState, err)
	}
	gotSnap, err := s2.ReadSnapshot()
	if err != nil || !bytes.Equal(gotSnap, snap) {
		t.Fatalf("snapshot mismatch: got %q err %v", gotSnap, err)
	}
}

func TestBadgerPrefixAndRangeScan(t *testing.T) {
	s, err := OpenBadger(filepath.Join(t.TempDir(), "scan"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer s.Close()

	keys := []string{"q/delayed/0010", "q/delayed/0020", "q/delayed/0030", "q/pending/0001"}
	for _, k := range keys {
		if err := s.Put([]byte(k), []byte("v-"+k)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}

	got, err := s.ScanPrefix([]byte("q/delayed/"), 2)
	if err != nil {
		t.Fatalf("scan prefix: %v", err)
	}
	if len(got) != 2 || string(got[0].Key) != "q/delayed/0010" || string(got[1].Key) != "q/delayed/0020" {
		t.Fatalf("unexpected prefix scan result: %+v", got)
	}

	rng, err := s.ScanRange([]byte("q/delayed/"), []byte("q/delayed/0025"), 10)
	if err != nil {
		t.Fatalf("scan range: %v", err)
	}
	if len(rng) != 2 || string(rng[1].Key) != "q/delayed/0020" {
		t.Fatalf("unexpected range scan result: %+v", rng)
	}
}
