package fs

import "os"

// probeHardLink reports whether dir supports creating hard links. The probe
// creates a temporary source and links it, then removes both names. A failed
// probe only means hard links are unsupported; callers must not treat it as a
// fatal construction error.
func probeHardLink(dir string) bool {
	source, err := os.CreateTemp(dir, ".hardlink-probe-*.tmp")
	if err != nil {
		return false
	}
	sourcePath := source.Name()
	linkPath := sourcePath + ".link"

	_, writeErr := source.Write([]byte{0})
	closeErr := source.Close()
	if writeErr != nil || closeErr != nil {
		_ = os.Remove(linkPath)
		_ = os.Remove(sourcePath)
		return false
	}

	linkErr := os.Link(sourcePath, linkPath)
	_ = os.Remove(linkPath)
	_ = os.Remove(sourcePath)
	return linkErr == nil
}
