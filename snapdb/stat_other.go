//go:build !linux && !darwin

package snapdb

import "os"

type sysStat_t = os.FileInfo

// Fallback for platforms without block-level stat: report logical size.
func blockBytes(info os.FileInfo) int64 {
	return info.Size()
}
