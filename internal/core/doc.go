// Package core holds the recall service's core domain logic.
//
// Per SR-7.1, packages under cmd/ must not import store packages directly.
// Binding packages (cmd/recall/*) parse and render only; all data-touching
// work is dispatched through core.
package core
