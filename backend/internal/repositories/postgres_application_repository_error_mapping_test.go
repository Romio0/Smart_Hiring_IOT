package repositories

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestMapApplicationCreateError(t *testing.T) {
	tests := []struct {
		name           string
		code           string
		constraintName string
		want           error
	}{
		{
			name:           "application primary key",
			code:           "23505",
			constraintName: "applications_pkey",
			want:           ErrApplicationAlreadyExists,
		},
		{
			name:           "job email unique constraint",
			code:           "23505",
			constraintName: "applications_job_id_email_key",
			want:           ErrApplicationAlreadyExists,
		},
		{
			name:           "job foreign key",
			code:           "23503",
			constraintName: "applications_job_id_fkey",
			want:           ErrJobNotFound,
		},
		{
			name:           "unknown unique constraint remains original error",
			code:           "23505",
			constraintName: "unrelated_unique_constraint",
			want:           nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pgErr := &pgconn.PgError{
				Code:           tt.code,
				ConstraintName: tt.constraintName,
			}

			got := mapApplicationCreateError(pgErr)
			if tt.want == nil {
				var actualPGErr *pgconn.PgError
				if !errors.As(got, &actualPGErr) {
					t.Fatalf("expected wrapped original *pgconn.PgError, got %T: %v", got, got)
				}
				if actualPGErr.ConstraintName != tt.constraintName {
					t.Fatalf("expected constraint %q, got %q", tt.constraintName, actualPGErr.ConstraintName)
				}
				return
			}
			if !errors.Is(got, tt.want) {
				t.Fatalf("expected %v, got %v", tt.want, got)
			}
		})
	}
}
