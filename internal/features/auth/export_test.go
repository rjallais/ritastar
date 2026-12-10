package auth

import "context"

// AcquireHashSlotForTest reserves an Argon2id worker slot until the returned release func is called.
func (s *Service) AcquireHashSlotForTest(ctx context.Context) (func(), error) {
	return s.acquireHashSlot(ctx)
}
