package connector

import (
	"cmp"
	"context"
	"maps"
	"slices"
)

// A later update of the other record can free the value. Only skip mode waits for it.
// By default the task stops at once, because every restart repeats the writes before
// the error.
func (s *bindingStore) holdRefused(r row, refused []rejection) bool {
	if s.releasing || r.deleted || s.resource.RejectedRecords != "skip" ||
		slices.ContainsFunc(refused, func(reason rejection) bool { return !reason.duplicate }) {
		return false
	}
	return s.hold(r)
}

// hold returns false if the row does not fit. The limit covers all bindings. A delete
// always fits, because it is small and follows a held write.
func (s *bindingStore) hold(r row) bool {
	if !r.deleted && *s.heldBytes+len(r.encoded) > maxPendingBytes {
		return false
	}
	*s.heldBytes += len(r.encoded)
	s.held[r.hash] = append(s.held[r.hash], r)
	return true
}

// A later write must not overtake a held one. If it does not fit, the held rows of
// its key get their second attempt now. Holding them again would never end.
func (s *bindingStore) holdLater(ctx context.Context, c *client, r row) (bool, error) {
	if s.held[r.hash] == nil {
		return false, nil
	}
	if s.hold(r) {
		return true, nil
	}
	if err := s.flush(ctx, c); err != nil {
		return false, err
	}
	s.releasing = true
	defer func() { s.releasing = false }()
	if err := s.release(ctx, c, r.hash); err != nil {
		return false, err
	}
	return false, s.flush(ctx, c)
}

func (s *bindingStore) takeHeld(hash [16]byte) []row {
	rows := s.held[hash]
	for _, r := range rows {
		*s.heldBytes -= len(r.encoded)
	}
	delete(s.held, hash)
	return rows
}

// release sends the held rows of a key in order.
func (s *bindingStore) release(ctx context.Context, c *client, hash [16]byte) error {
	for _, r := range s.takeHeld(hash) {
		if err := s.enqueue(ctx, c, r); err != nil {
			return err
		}
	}
	return nil
}

// releaseHeld gives each refused row its second attempt. Another refusal skips it.
func (s *bindingStore) releaseHeld(ctx context.Context, c *client) error {
	s.releasing = true
	defer func() { s.releasing = false }()
	hashes := slices.SortedFunc(maps.Keys(s.held), func(a, b [16]byte) int {
		return cmp.Compare(s.held[a][0].document, s.held[b][0].document)
	})
	for _, hash := range hashes {
		if err := s.release(ctx, c, hash); err != nil {
			return err
		}
	}
	return s.flush(ctx, c)
}

// finish runs when the binding's documents end, before other bindings are written.
func (s *bindingStore) finish(ctx context.Context, c *client) error {
	s.seen = nil
	if err := s.flush(ctx, c); err != nil || len(s.held) == 0 {
		return err
	}
	return s.releaseHeld(ctx, c)
}
