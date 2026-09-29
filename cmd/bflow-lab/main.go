// Command bflow-lab is not built. It was to be one process running the lab
// chain, payer, agent and claim over loopback with the scenarios and the F1
// done-check (bflow design 6). Today bflow-sim does that job: it runs the
// whole channel end to end in one process on the synthetic lab chain, and
// `bflow-sim chain` serves the lab chain to the daemons.
package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "bflow-lab: not built; use bflow-sim (the end-to-end simulation) and `bflow-sim chain` (the lab chain for the daemons)")
	os.Exit(2)
}
