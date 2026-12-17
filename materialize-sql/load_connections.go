package sql

// LoadConnections spreads bindings over the connections of a connector that
// evaluates loads on at most limit connections at once, and at least one. It
// returns how many connections to open, which is at least one, and the
// connection of each binding. Standard bindings take turns over the
// connections. Delta updates bindings are never loaded, and get the first.
func LoadConnections(bindings []Table, limit int) (int, []int) {
	limit = max(limit, 1)
	var conns = make([]int, len(bindings))
	var standard int
	for i, b := range bindings {
		if !b.DeltaUpdates {
			conns[i] = standard % limit
			standard++
		}
	}
	return max(1, min(standard, limit)), conns
}
