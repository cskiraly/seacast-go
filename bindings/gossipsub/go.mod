module github.com/cskiraly/seacast-go/bindings/gossipsub

go 1.26.6

require github.com/cskiraly/seacast-go v0.2.0

require github.com/golang/snappy v1.0.1-0.20260716114414-9ae09f520e93 // indirect

// The core this binding is developed against, until the core's release that has the driver and
// wire packages: at that release this replace goes, and the require names it.
replace github.com/cskiraly/seacast-go => ../..
