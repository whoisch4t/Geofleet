package bus_test

import (
	"context"
	"sync"
	"testing"

	"geofleet/internal/bus"
	"geofleet/internal/jstest"
)

func TestEpochIncreases(t *testing.T) {
	s := jstest.Start(t)
	_, js := s.Connect()
	jstest.Setup(t, js)
	ctx := context.Background()

	var last uint64
	for range 5 {
		e, err := bus.Epoch(ctx, js, "sim1")
		if err != nil {
			t.Fatal(err)
		}
		if e <= last {
			t.Fatalf("epoch %d after %d", e, last)
		}
		last = e
	}
	other, err := bus.Epoch(ctx, js, "sim2")
	if err != nil {
		t.Fatal(err)
	}
	if other != 1 {
		t.Fatalf("first epoch of a new producer = %d, want 1", other)
	}
}

func TestEpochConcurrent(t *testing.T) {
	s := jstest.Start(t)
	_, js := s.Connect()
	jstest.Setup(t, js)

	const n = 8
	got := make([]uint64, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			e, err := bus.Epoch(context.Background(), js, "sim1")
			if err != nil {
				t.Error(err)
			}
			got[i] = e
		})
	}
	wg.Wait()
	seen := map[uint64]bool{}
	for _, e := range got {
		if e == 0 || seen[e] {
			t.Fatalf("epochs %v are not distinct", got)
		}
		seen[e] = true
	}
}

func TestEpochSurvivesRestart(t *testing.T) {
	s := jstest.Start(t)
	_, js := s.Connect()
	jstest.Setup(t, js)
	ctx := context.Background()
	before, err := bus.Epoch(ctx, js, "sim1")
	if err != nil {
		t.Fatal(err)
	}

	s.Down()
	s.Up()
	_, js = s.Connect()
	jstest.Setup(t, js)
	after, err := bus.Epoch(ctx, js, "sim1")
	if err != nil {
		t.Fatal(err)
	}
	if after <= before {
		t.Fatalf("epoch after server restart %d, before %d", after, before)
	}
}
