// Package buildinfo carries the version stamped into the binaries at build
// time with -ldflags.
package buildinfo

import "strings"

// Values set by the build.
var (
	// Version is the release version, e.g. v0.1.0.
	Version = "dev"
	// Commit is the git commit the binary was built from.
	Commit = "unknown"
	// Date is the build date in RFC 3339.
	Date = "unknown"
)

// String returns a one-line version description.
func String() string {
	parts := []string{Version}
	if Commit != "" && Commit != "unknown" {
		if len(Commit) > 12 {
			parts = append(parts, Commit[:12])
		} else {
			parts = append(parts, Commit)
		}
	}
	if Date != "" && Date != "unknown" {
		parts = append(parts, Date)
	}
	return strings.Join(parts, " ")
}

// UserAgent returns the HTTP user agent of the CLI.
func UserAgent(name string) string {
	return name + "/" + Version
}
