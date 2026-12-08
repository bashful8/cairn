package natsbus

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/leandrolor/cairn/internal/domain"
)

// Verifies: R-ING-02
func TestChunksSplitBySizeAndHaveStableIDs(t *testing.T) {
	app := uuid.New()
	var events []*domain.Event
	for range 40 {
		events = append(events, &domain.Event{
			EventID: uuid.New(), AppID: app,
			Payload: json.RawMessage(`{"pad":"` + strings.Repeat("x", 30_000) + `"}`),
		})
	}
	got, err := chunks(events)
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, c := range got {
		if len(c.data) > maxMessage+1 {
			t.Errorf("chunk of %d bytes", len(c.data))
		}
		var in []domain.Event
		if err := json.Unmarshal(c.data, &in); err != nil {
			t.Fatal(err)
		}
		total += len(in)
	}
	if len(got) < 2 || total != 40 {
		t.Fatalf("%d chunks, %d events", len(got), total)
	}

	two, err := chunks(events[:2])
	if err != nil {
		t.Fatal(err)
	}
	swapped, err := chunks([]*domain.Event{events[1], events[0]})
	if err != nil {
		t.Fatal(err)
	}
	other, err := chunks(events[:1])
	if err != nil {
		t.Fatal(err)
	}
	if two[0].id != swapped[0].id || two[0].id == other[0].id {
		t.Error("dedup id must depend on the set of events only")
	}
}
