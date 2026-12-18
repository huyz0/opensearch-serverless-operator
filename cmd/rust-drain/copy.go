package main

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

// maxCopyBytes bounds what one copy writes: the node accepts native
// libraries up to 128 MiB, and a plugin may carry a few files.
const maxCopyBytes = 512 << 20

// copyTree copies source into directory: a regular file lands as
// directory/<its name>, a directory's tree lands under directory. Only
// regular files and directories are copied; a symlink, device or other file
// fails the copy, so nothing outside source can be reached through it.
// Files keep their execute bit and lose every write bit. Each file is
// written under a temporary name and renamed over its target, so a copy run
// again into the same directory, as a restarted init container does,
// replaces what an earlier run left.
func copyTree(source, directory string) error {
	info, err := os.Lstat(source)
	if err != nil {
		return err
	}
	budget := int64(maxCopyBytes)
	if info.Mode().IsRegular() {
		return copyFile(source, filepath.Join(directory, filepath.Base(source)), info, &budget)
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is neither a regular file nor a directory", source)
	}
	return filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		target := filepath.Join(directory, rel)
		info, err := entry.Info()
		if err != nil {
			return err
		}
		switch {
		case info.IsDir():
			return os.MkdirAll(target, 0o755)
		case info.Mode().IsRegular():
			return copyFile(path, target, info, &budget)
		default:
			return fmt.Errorf("%s is neither a regular file nor a directory", path)
		}
	})
}

func copyFile(source, target string, info fs.FileInfo, budget *int64) error {
	if info.Size() > *budget {
		return errors.New("plugin files exceed the copy bound")
	}
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }() // read only: a close error loses nothing
	mode := fs.FileMode(0o444)
	if info.Mode()&0o111 != 0 {
		mode = 0o555
	}
	partial := target + ".partial"
	_ = os.Remove(partial) // left by an earlier, interrupted run
	out, err := os.OpenFile(partial, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	written, err := io.Copy(out, io.LimitReader(in, *budget+1))
	*budget -= written
	if closeErr := out.Close(); err == nil {
		err = closeErr
	}
	if err == nil && *budget < 0 {
		err = errors.New("plugin files exceed the copy bound")
	}
	if err != nil {
		_ = os.Remove(partial)
		return err
	}
	return os.Rename(partial, target)
}
