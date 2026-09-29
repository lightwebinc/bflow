// Command bflow-audit is not built. It was to be the offline audit: a
// settlement BEEF, a leaf and its proof, verified against the on-chain usage
// root alone (bflow design 6). Today the simulation's in-process audit
// (bflow-sim) does this: it SPV-verifies a mined settlement and proves one
// leaf against the usage root in its PPF payload from the proof bytes alone.
package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "bflow-audit: not built; the audit runs in process in bflow-sim (settlement SPV-verified, one leaf proven against the on-chain usage root)")
	os.Exit(2)
}
