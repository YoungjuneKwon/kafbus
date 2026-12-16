package server

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// errInvalidDuration is shared by the small parameter parsers.
var errInvalidDuration = errors.New("invalid value")

// parseWait parses a wait value, falling back when it is empty or invalid.
func parseWait(v string, fallback time.Duration) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return fallback
	}
	d, err := parseDurationLoose(v)
	if err != nil {
		return fallback
	}
	return d
}

// parseDurationLoose parses "30s", "1m30s" or a bare number of seconds.
func parseDurationLoose(v string) (time.Duration, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, errInvalidDuration
	}
	if n, err := strconv.ParseFloat(v, 64); err == nil {
		if n < 0 {
			return 0, errInvalidDuration
		}
		return time.Duration(n * float64(time.Second)), nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, errInvalidDuration
	}
	if d < 0 {
		return 0, errInvalidDuration
	}
	return d, nil
}

// parseBool accepts the usual textual booleans.
func parseBool(v string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on", "y", "t":
		return true, nil
	case "0", "false", "no", "off", "n", "f":
		return false, nil
	default:
		return false, errInvalidDuration
	}
}

// parsePositiveInt parses a positive integer.
func parsePositiveInt(v string) (int, error) {
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil || n <= 0 {
		return 0, errInvalidDuration
	}
	return n, nil
}

// firstNonEmpty returns the first non-empty value.
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// contextWithTimeout derives a bounded context from the request.
func contextWithTimeout(r *http.Request, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), d)
}
