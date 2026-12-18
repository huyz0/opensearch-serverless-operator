// Package lifecycle names the interface between the operator and the node
// image's lifecycle helper (cmd/rust-drain): its path, its commands and the
// environment it reads. Both sides import these names, so they cannot drift.
package lifecycle

const (
	// Binary is where the node image holds the helper.
	Binary = "/usr/local/bin/oss-rust-drain"
	// Ready makes the helper the readiness probe.
	Ready = "ready"
	// Live makes the helper the startup and liveness probe: it passes on any
	// answer from the node's HTTP listener, whatever the status, and fails
	// only when the node does not answer in time.
	Live = "live"
	// Drain drains the node; the helper also drains with no argument.
	Drain = "drain"
	// Copy copies a file, or a directory tree of regular files, into a
	// directory: "copy <source> <directory>". It delivers plugin files from
	// a plugin image, which need hold no tool of its own.
	Copy = "copy"
	// EnvUser and EnvPassword carry the security admin's credentials. When
	// EnvUser is set, the helper sends both as basic auth.
	EnvUser     = "SECURITY_ADMIN_USER"
	EnvPassword = "SECURITY_ADMIN_PASSWORD"
)
