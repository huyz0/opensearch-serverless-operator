// Command bcrypt-hash prints the bcrypt hash of the password on standard
// input, for the password-hash key of an instance's admin Secret. It reads
// the password from stdin so it never appears in a process listing.
package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

func main() {
	hash, err := hashFrom(os.Stdin)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bcrypt-hash:", err)
		os.Exit(1)
	}
	fmt.Println(hash)
}

// hashFrom hashes the first line of r, without its line ending.
func hashFrom(r io.Reader) (string, error) {
	line, err := bufio.NewReader(io.LimitReader(r, 73)).ReadString('\n')
	if err != nil && err != io.EOF {
		return "", err
	}
	password := strings.TrimRight(line, "\r\n")
	if password == "" {
		return "", fmt.Errorf("no password on standard input")
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(hash), nil
}
