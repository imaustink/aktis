//go:build linux

package extract

import (
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// stage puts pdf in an anonymous in-memory file the child reads as
// /dev/fd/3: seekable, invisible to every other process, and needing no
// writable filesystem. An explicit dir (tests) or a kernel without memfd
// falls back to a temp file.
func stage(dir string, pdf []byte) (*staged, error) {
	if dir != "" {
		return stageTempFile(dir, pdf)
	}
	fd, err := unix.MemfdCreate("broker-pdf", unix.MFD_CLOEXEC)
	if err != nil {
		return stageTempFile(dir, pdf)
	}
	f := os.NewFile(uintptr(fd), "broker-pdf")
	if _, err := f.Write(pdf); err != nil {
		_ = f.Close()
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &staged{path: "/dev/fd/3", extra: []*os.File{f}, cleanup: func() { _ = f.Close() }}, nil
}
