//go:build linux || darwin

package levisdb

import "os"

// fsync fsyncs f unless noSync (Options.NoSync) drops every fsync.
func fsync(f *os.File, noSync bool) error {
	if noSync {
		return nil
	}
	return f.Sync()
}

// syncDir fsyncs the directory at path unless noSync drops every fsync.
func syncDir(path string, noSync bool) error {
	if noSync {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = f.Sync()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
