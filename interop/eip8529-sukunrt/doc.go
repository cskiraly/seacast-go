// Package interop tests the Waggle binding's EIP-8529 format, with package eip8529's aggregates,
// against go-waggle's woof package: each side reads what the other writes, and nodes of both kinds
// on one network reassemble each other's aggregates. It holds tests only, and is a module of its own
// so that the binding keeps its released go-waggle: this module selects the go-waggle the woof
// package is on.
package interop
