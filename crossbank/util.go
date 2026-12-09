package crossbank

import "os"

// readFileAll reads an entire file. It is a small indirection so tests and
// diagnostics share one helper.
func readFileAll(path string) ([]byte, error) {
	return os.ReadFile(path)
}
