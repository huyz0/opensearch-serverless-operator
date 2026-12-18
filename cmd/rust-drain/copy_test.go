package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCopyTreeCopiesRegularFilesReadOnly(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	if err := os.MkdirAll(filepath.Join(src, "lib"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "lib", "p.so"), []byte("elf"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "README"), []byte("hi"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run("", []string{"copy", src, dst}, nil, credentials{}); err != nil {
		t.Fatal(err)
	}
	for name, mode := range map[string]os.FileMode{"lib/p.so": 0o555, "README": 0o444} {
		info, err := os.Stat(filepath.Join(dst, name))
		if err != nil || info.Mode().Perm() != mode {
			t.Fatalf("%s: %v %v", name, info, err)
		}
	}
	// A single file lands under its own name.
	one := t.TempDir()
	if err := copyTree(filepath.Join(src, "README"), one); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(one, "README")); err != nil || string(b) != "hi" {
		t.Fatalf("%q %v", b, err)
	}
}

func TestCopyTreeRefusesSymlinksAndExistingFiles(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	if err := os.Symlink("/etc/passwd", filepath.Join(src, "escape")); err != nil {
		t.Fatal(err)
	}
	if err := copyTree(src, dst); err == nil || !strings.Contains(err.Error(), "neither") {
		t.Fatalf("symlink copied: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(dst, "escape")); !os.IsNotExist(err) {
		t.Fatal("symlink left in the target")
	}
	if err := copyTree(filepath.Join(src, "escape"), dst); err == nil {
		t.Fatal("a symlink source was copied")
	}
	file := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := copyTree(file, dst); err != nil {
		t.Fatal(err)
	}
	if err := copyTree(file, dst); err == nil {
		t.Fatal("an existing file was overwritten")
	}
}

func TestCopyFileStopsAtTheBound(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	file := filepath.Join(src, "big")
	if err := os.WriteFile(file, make([]byte, 10), 0o644); err != nil {
		t.Fatal(err)
	}
	info, _ := os.Stat(file)
	budget := int64(9)
	if err := copyFile(file, filepath.Join(dst, "big"), info, &budget); err == nil {
		t.Fatal("copied past the bound")
	}
}
