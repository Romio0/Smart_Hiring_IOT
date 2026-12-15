package workers

import (
	"context"

	"github.com/Romio0/Smart_Hiring_IOT/backend/internal/integrations/kafka"
)

// ApplicationHandler processes an accepted application.
type ApplicationHandler interface {
	HandleApplication(
		ctx context.Context,
		message kafka.ApplicationMessage,
	) error
}
