package main

// FAKEFAIL is a deliberately-failing experiment unit used to exercise the
// lcslurm resume path. It builds cleanly (so it does not poison the shared
// build) but always exits non-zero at run time, simulating a real experiment
// failure that should be resumable.
//
// For the acceptance demo the unit is "fixed" in place (see resume step): the
// binary is replaced with a no-op that exits 0, mirroring how a real failed
// experiment would be corrected and re-run.

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "FAKEFAIL: deliberate failure for resume testing")
	os.Exit(3)
}
