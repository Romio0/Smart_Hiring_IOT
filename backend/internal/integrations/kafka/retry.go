package kafka

import (
	"context"
	"fmt"
	"time"
)

// retryUntilSuccess retries an operation until it succeeds or the context
// is cancelled. The delay grows exponentially and is capped at 30 seconds.
func retryUntilSuccess(
	ctx context.Context,
	operation string,
	fn func() error,
) error {
	delay := time.Second

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := fn()
		if err == nil {
			return nil
		}

		fmt.Printf(
			"Kafka retry: operation=%s error=%v retry_in=%s\n",
			operation,
			err,
			delay,
		)

		timer := time.NewTimer(delay)

		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()

		case <-timer.C:
		}

		delay *= 2
		if delay > 30*time.Second {
			delay = 30 * time.Second
		}
	}
}
