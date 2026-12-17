package repositories

import (
	"context"
	"fmt"
	"strings"
)

func (r *PostgresApplicationRepository) Delete(ctx context.Context, applicationID string) error {
	if strings.TrimSpace(applicationID) == "" {
		return ErrInvalidInput
	}
	if _, err := r.pool.Exec(ctx, `DELETE FROM applications WHERE application_id = $1`, applicationID); err != nil {
		return fmt.Errorf("delete application: %w", err)
	}
	return nil
}
