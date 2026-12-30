//go:build windows

package got

import "errors"

func makeFIFO(string) error {
	return errors.New("live decryption is not supported on Windows")
}

func unblockFIFOWriter(string, <-chan struct{}) {}
