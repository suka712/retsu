//go:build !linux && !darwin

package node

func machineMemory() int64 { return 0 }
