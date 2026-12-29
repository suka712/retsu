package node

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
)

// machineMemory is the machine's memory, or less if a control group, such as a
// container or a systemd unit with MemoryMax, allows less.
func machineMemory() int64 {
	total := int64(0)
	b, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for s := bufio.NewScanner(bytes.NewReader(b)); s.Scan(); {
		if _, err := fmt.Sscanf(s.Text(), "MemTotal: %d kB", &total); err == nil {
			total <<= 10
			break
		}
	}
	b, _ = os.ReadFile("/proc/self/cgroup")
	for line := range strings.Lines(string(b)) {
		group, ok := strings.CutPrefix(strings.TrimSpace(line), "0::")
		// Any group above this one may set the limit.
		for dir := path.Clean(group); ok; dir = path.Dir(dir) {
			b, _ := os.ReadFile(path.Join("/sys/fs/cgroup", dir, "memory.max"))
			if n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64); err == nil {
				total = min(total, n)
			}
			ok = dir != "/" && dir != "."
		}
	}
	return total
}
