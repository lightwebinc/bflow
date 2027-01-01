//go:build !stationsplit

package station

// split: this build leaves the package's tests to other jobs (see
// split_on_test.go).
const split = false
