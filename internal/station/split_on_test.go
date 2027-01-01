//go:build stationsplit

package station

// split: this build leaves the package's tests to other jobs. CI builds its
// go job with this tag and runs these tests under -race in the station race
// jobs (scripts/station-shard.sh), several side by side.
const split = true
