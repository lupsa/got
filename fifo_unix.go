//go:build !windows

package got

import (
	"os"
	"syscall"
)

func makeFIFO(path string) error {
	return syscall.Mkfifo(path, 0600)
}

// unblockFIFOWriter lets a writer that is stuck opening the FIFO continue when
// the process that should have read it is gone. It holds a read end open until
// opened is closed.
func unblockFIFOWriter(path string, opened <-chan struct{}) {
	r, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return
	}
	<-opened
	_ = r.Close()
}
