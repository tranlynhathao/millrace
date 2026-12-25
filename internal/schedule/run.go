package schedule

import (
	"context"
	"time"
)

// Loop calls fire until it says that nothing is due, then waits for a poll to
// pass, until ctx ends. What failed is still due: fire is told to pass over it
// until the next poll.
func Loop[T comparable](ctx context.Context, poll time.Duration,
	fire func(ctx context.Context, skip []T) (id T, fired bool, err error), failed func(T, error)) {
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	for {
		var skip []T
		for ctx.Err() == nil && len(skip) < 10 { // that many failures: a dependency is down
			id, fired, err := fire(ctx, skip)
			if err != nil {
				if ctx.Err() == nil {
					failed(id, err)
				}
				var none T
				if id == none {
					break // nothing was read: the database is out of reach
				}
				skip = append(skip, id)
			} else if !fired {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
