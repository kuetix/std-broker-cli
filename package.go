// Package brokercli is the kqm command-line client: ping, send, receive, tail,
// peek and stats. Every command is a WSL workflow (workflows/cli/*.wsl) over
// std-amqp (AMQP 1.0) and the broker's REST API; cmd/kqm only parses flags and
// prints. The workflows are embedded, so the binary needs no files on disk.
package brokercli

import "embed"

//go:embed workflows
var WorkflowsFS embed.FS

const WorkflowsFSPath = "workflows"
