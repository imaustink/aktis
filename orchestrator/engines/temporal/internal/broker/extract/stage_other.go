//go:build !linux

package extract

// stage writes pdf to a temp file; memfd is Linux-only.
func stage(dir string, pdf []byte) (*staged, error) {
	return stageTempFile(dir, pdf)
}
