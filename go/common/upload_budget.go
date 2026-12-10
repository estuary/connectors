package common

import (
	"context"
	"sync"

	"golang.org/x/sync/semaphore"
)

// uploadBudgetPercent is the share of the container memory limit that uploads
// in the process may hold at once.
const uploadBudgetPercent = 50

// MemoryBudget bounds the bytes held by its holders at once.
type MemoryBudget struct {
	sem  *semaphore.Weighted
	size int64
}

func NewMemoryBudget(size int64) *MemoryBudget {
	size = max(1, size)
	return &MemoryBudget{sem: semaphore.NewWeighted(size), size: size}
}

// Acquire blocks until n bytes are free, or ctx is done. A request larger than
// the whole budget waits for every other holder and then runs alone. The
// returned release may be called more than once.
func (b *MemoryBudget) Acquire(ctx context.Context, n int64) (release func(), err error) {
	n = min(max(1, n), b.size)
	if err := b.sem.Acquire(ctx, n); err != nil {
		return nil, err
	}
	return sync.OnceFunc(func() { b.sem.Release(n) }), nil
}

var uploadBudget = sync.OnceValue(func() *MemoryBudget {
	return NewMemoryBudget(MemoryLimit() * uploadBudgetPercent / 100)
})

// UploadBudget is the process-wide budget shared by every staged-file upload.
// It is sized from MemoryLimit on first use.
func UploadBudget() *MemoryBudget {
	return uploadBudget()
}
