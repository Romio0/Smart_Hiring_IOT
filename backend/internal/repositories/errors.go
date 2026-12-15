package repositories

import "errors"

var (
	ErrJobNotFound      = errors.New("job not found")
	ErrJobAlreadyExists = errors.New("job already exists")
	ErrJobClosed        = errors.New("job is closed")

	ErrApplicationNotFound      = errors.New("application not found")
	ErrApplicationAlreadyExists = errors.New("application already exists")
	ErrApplicationReplay        = errors.New("application replay")
	ErrDuplicateApplication     = errors.New("candidate already applied to this job")
	ErrBatchTooLarge            = errors.New("application batch exceeds 1000 items")

	ErrInvalidInput = errors.New("invalid repository input")

	ErrJobChangeAlreadyExists   = errors.New("job change already exists")
	ErrUnsupportedJobChangeType = errors.New("unsupported job change type")
)

type ApplicationValidationError struct {
	Code string
}

func (e *ApplicationValidationError) Error() string {
	return "invalid application: " + e.Code
}

func (e *ApplicationValidationError) Unwrap() error {
	return ErrInvalidInput
}
