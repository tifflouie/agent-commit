package crash

import "testing"

func hits(h *Hooks, p Point) (crashed bool) {
	defer func() { _, crashed = IsCrash(recover()) }()
	h.Hit(p)
	return false
}

func TestDisarm(t *testing.T) {
	h := &Hooks{}
	h.Arm(PartAfterVoteLog)
	h.Disarm(PartAfterVoteLog)
	if hits(h, PartAfterVoteLog) {
		t.Fatal("a disarmed point crashed")
	}
	h.Disarm(PartAfterVoteLog) // disarming again, or a point never armed, does nothing
	h.Arm(PartAfterVoteLog)
	if !hits(h, PartAfterVoteLog) {
		t.Fatal("arming again after Disarm didn't crash")
	}
	var none *Hooks
	none.Disarm(PartAfterVoteLog) // nil Hooks: no panic
}
