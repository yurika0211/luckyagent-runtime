//go:build !windows

package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "lh-capture is a Windows host helper (build with GOOS=windows)")
	os.Exit(2)
}
