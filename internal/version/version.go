// Package version exposes build metadata, injected at link time via -ldflags.
package version

// Version and Commit are overridden by the Makefile at build time.
var (
	Version = "dev"
	Commit  = "none"
)

// String returns a human-readable build identifier.
func String() string { return Version + " (" + Commit + ")" }
