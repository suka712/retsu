package node

import "golang.org/x/sys/unix"

func machineMemory() int64 {
	n, _ := unix.SysctlUint64("hw.memsize")
	return int64(n)
}
