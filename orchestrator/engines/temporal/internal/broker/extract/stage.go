package extract

import "os"

// staged is a PDF made available to the pdftotext child at path.
type staged struct {
	path string
	// extra are files the child inherits (ExtraFiles: the first is fd 3).
	extra   []*os.File
	cleanup func()
}

// stageTempFile writes pdf to a private temp file in dir ("" for
// os.TempDir()).
func stageTempFile(dir string, pdf []byte) (*staged, error) {
	f, err := os.CreateTemp(dir, "broker-*.pdf")
	if err != nil {
		return nil, err
	}
	remove := func() { _ = os.Remove(f.Name()) }
	if _, err := f.Write(pdf); err != nil {
		_ = f.Close()
		remove()
		return nil, err
	}
	if err := f.Close(); err != nil {
		remove()
		return nil, err
	}
	return &staged{path: f.Name(), cleanup: remove}, nil
}
