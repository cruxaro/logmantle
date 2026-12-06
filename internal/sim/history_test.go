package sim

import "testing"

func TestHistoryModel(t *testing.T) {
	put := func(start, end int64, offset uint64, value string) Operation {
		return Operation{Kind: "append", Payload: value, Invoked: start, Returned: end,
			Outcome: success, Result: &Receipt{Offset: offset, Payload: value, Found: true}}
	}
	get := func(start, end int64, offset uint64, value string, found bool) Operation {
		return Operation{Kind: "read", Offset: offset, Invoked: start, Returned: end,
			Outcome: success, Result: &Receipt{Offset: offset, Payload: value, Found: found}}
	}
	ambiguous := Operation{Kind: "append", Payload: "may commit", Invoked: 1, Returned: 2, Outcome: unknown}
	incomplete := ambiguous
	incomplete.Returned, incomplete.Outcome = 0, pending
	for _, test := range []struct {
		name, want string
		history    []Operation
	}{
		{"ordered", "ok", []Operation{put(1, 2, 1, "a"), get(3, 4, 1, "a", true)}},
		{"overlap", "ok", []Operation{put(1, 4, 1, "a"), get(2, 3, 1, "", false)}},
		{"wrong offset", "illegal", []Operation{put(1, 2, 2, "a")}},
		{"stale read", "illegal", []Operation{put(1, 2, 1, "a"), get(3, 4, 1, "", false)}},
		{"fabricated event", "illegal", []Operation{get(1, 2, 1, "a", true)}},
		{"duplicate offset", "illegal", []Operation{put(1, 2, 1, "a"), put(1, 2, 1, "b")}},
		{"ambiguous and absent", "ok", []Operation{ambiguous, get(3, 4, 1, "", false)}},
		{"ambiguous and visible later", "ok", []Operation{ambiguous, get(3, 4, 1, "", false), get(5, 6, 1, "may commit", true)}},
		{"pending and visible", "ok", []Operation{incomplete, get(3, 4, 1, "may commit", true)}},
		{"ambiguous wrong value", "illegal", []Operation{ambiguous, get(3, 4, 1, "different", true)}},
		{"rejected has no effect", "illegal", []Operation{
			{Kind: "append", Payload: "rejected", Invoked: 1, Returned: 2, Outcome: rejected},
			get(3, 4, 1, "rejected", true),
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := checkHistory(test.history); got != test.want {
				t.Fatalf("history check = %s, want %s", got, test.want)
			}
		})
	}
}

func TestHistoryBoundsAreInconclusive(t *testing.T) {
	ambiguous := make([]Operation, maxAmbiguousAppends+1)
	for i := range ambiguous {
		ambiguous[i] = Operation{Kind: "append", Outcome: unknown, Invoked: int64(i + 1)}
	}
	if got := checkHistory(ambiguous); got != "inconclusive" {
		t.Fatalf("ambiguity bound result = %s", got)
	}
	if got := checkHistory(make([]Operation, maxHistory+1)); got != "inconclusive" {
		t.Fatalf("history size bound result = %s", got)
	}
}

func TestStreamHistoryRejectsImpossibleResults(t *testing.T) {
	put := Operation{Kind: "produce", Actor: "a", Producer: "p", Sequence: 1, Payload: "a", Outcome: success,
		Invoked: 1, Returned: 2, Result: &Receipt{Offset: 1, Payload: "a", Found: true}}
	retry := put
	retry.Invoked, retry.Returned = 3, 4
	retry.Result = &Receipt{Offset: 2, Payload: "a", Found: true}
	cp := Operation{Kind: "checkpoint", Actor: "a", Group: "g", Offset: 1, Outcome: success,
		Invoked: 3, Returned: 4, Result: &Receipt{Offset: 1}}
	for _, h := range [][]Operation{
		{put, retry},
		{cp},
		{put, cp, {Kind: "read-checkpoint", Actor: "a", Group: "g", Invoked: 5, Returned: 6, Outcome: success, Result: &Receipt{Offset: 0}}},
		{put, {Kind: "produce", Actor: "a", Producer: "p", Sequence: 2, Payload: "b", Invoked: 3, Returned: 4, Outcome: rejected, Semantic: "sequence"}},
	} {
		if checkHistory(h) != "illegal" {
			t.Fatalf("invalid stream history accepted: %+v", h)
		}
	}
	uncertain := put
	uncertain.Outcome, uncertain.Result = unknown, nil
	retry.Result = &Receipt{Offset: 1, Payload: "a", Found: true, Duplicate: true}
	if checkHistory([]Operation{uncertain, retry}) != "ok" {
		t.Fatal("ambiguous append with a later exact retry was rejected")
	}
}
