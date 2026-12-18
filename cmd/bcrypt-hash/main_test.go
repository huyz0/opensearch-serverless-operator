package main

import (
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

func TestHashFromMatchesThePasswordWithoutItsLineEnding(t *testing.T) {
	hash, err := hashFrom(strings.NewReader("s3cret-pass\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bcrypt.CompareHashAndPassword([]byte(hash), []byte("s3cret-pass")); err != nil {
		t.Fatalf("hash %q does not match the password: %v", hash, err)
	}
}

func TestHashFromRefusesAnEmptyPassword(t *testing.T) {
	if _, err := hashFrom(strings.NewReader("\n")); err == nil {
		t.Fatal("an empty password was hashed")
	}
}

func TestHashFromRefusesAPasswordLongerThanBcryptReads(t *testing.T) {
	if _, err := hashFrom(strings.NewReader(strings.Repeat("a", 80))); err == nil {
		t.Fatal("a password past bcrypt's 72 bytes was hashed")
	}
}
