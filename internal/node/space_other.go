//go:build !linux && !darwin

package node

func diskSpace(string) (free, total int64) { return 0, 0 }
