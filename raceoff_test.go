//go:build !race

package seacast

// raceOn: the race detector is on, and its instrumentation allocates.
const raceOn = false
