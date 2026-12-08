//go:build linux || darwin

package snapdb

import "syscall"

type sysStat_t = syscall.Stat_t

// blockBytes returns the actual allocated disk block size in bytes.
func blockBytes(st *sysStat_t) int64 {
	return st.Blocks * 512
}
