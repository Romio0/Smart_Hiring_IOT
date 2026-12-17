package kafka

import (
	"errors"
	"fmt"
)

var ErrPermanent = errors.New("permanent application error")

func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrPermanent, err)
}
