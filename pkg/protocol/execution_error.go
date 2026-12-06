package protocol

import (
	"context"
	"errors"
)

// ExecutionError carries only an allowlisted diagnostic; it is not terminal
// evidence and must never release a workspace reservation.
type ExecutionError struct{ Code string }

func (e *ExecutionError) Error() string { return e.Code }
func (e *ExecutionError) Unwrap() error { return ErrUnavailable }
func ExecutionCode(err error) string {
	var native *ExecutionError
	if errors.As(err, &native) {
		if code := NativeDiagnosticCode(native.Code); code != "" {
			return code
		}
		switch native.Code {
		case "provider_protocol_error", "provider_timeout", "provider_stream_closed", "provider_native_error", "provider_context_limit":
			return native.Code
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "provider_timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "provider_cancel_unconfirmed"
	}
	return "provider_execution_uncertain"
}

func NativeDiagnosticCode(code string) string {
	switch code {
	case "provider_context_limit", "provider_balance_insufficient", "provider_authentication_failed", "provider_rate_limited", "provider_model_unavailable", "provider_native_error":
		return code
	}
	return ""
}
