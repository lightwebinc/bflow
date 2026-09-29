// Command bflow-claim is not built. It was to be the bound-mode claim
// service, the treasury stand-in holding the payee key (bflow design 6).
// Today bflow-payee holds the payee key itself as the labelled claim
// stand-in, and bflow-agent verifies with public keys only by reading the
// payee's tee. Treasury custody is a named commercial seam (docs/seams.md).
package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "bflow-claim: not built; bflow-payee holds the payee key as the claim stand-in and bflow-agent verifies by reading its tee")
	os.Exit(2)
}
