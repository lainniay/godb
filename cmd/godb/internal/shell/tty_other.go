//go:build !darwin && !dragonfly && !freebsd && !netbsd && !openbsd && !linux

package shell

import "os"

func isTerminal(file *os.File) bool {
	info, err := file.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}
