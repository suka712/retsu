package node

import (
	"testing"

	"github.com/hashicorp/raft"
)

func TestOnlyNewAnswersCount(t *testing.T) {
	servers := []raft.Server{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d", Suffrage: raft.Nonvoter}}
	a := newAnswers()
	before := a.sending()
	read := a.begin()
	after := a.sending()
	for _, x := range []struct {
		from         raft.ServerID
		term, number uint64
		want         bool
	}{
		{"b", 5, before, false}, // sent before the read
		{"c", 5, before, false},
		{"d", 5, after, false}, // has no vote
		{"b", 4, after, false}, // from another term
		{"c", 5, after, true},
		{"c", 5, before, true}, // late, and changes nothing
	} {
		a.add(x.from, x.term, x.number)
		if got := a.majority(servers, "a", 5, read); got != x.want {
			t.Errorf("%v after an answer from %s in term %d to number %d", got, x.from, x.term, x.number)
		}
	}
	if a.majority(servers, "a", 5, a.begin()) {
		t.Error("a later read needs newer answers")
	}
	if !a.majority(servers[:1], "a", 5, a.begin()) {
		t.Error("a node on its own has nobody to ask")
	}
}
