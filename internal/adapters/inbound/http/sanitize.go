package http

import "strings"

// sanitizeForLog strips CR/LF from a value before it is written to a log line
// (CWE-117 log injection).
func sanitizeForLog(s string) string {
	return strings.NewReplacer("\n", "", "\r", "").Replace(s)
}
