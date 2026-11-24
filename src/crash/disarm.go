package crash

// Disarm removes p if it is armed and hasn't fired yet, so a point armed for
// one operation can't crash a later one when that operation ended some other
// way (the demo's coordinator-crash trip, when the coordinator is killed
// before it reaches the point). Safe on a nil *Hooks.
func (h *Hooks) Disarm(p Point) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.armed, p)
}
