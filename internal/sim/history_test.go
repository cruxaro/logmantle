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
