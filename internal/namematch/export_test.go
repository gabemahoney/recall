package namematch

// Test-only exports for the external test package.

// MinFormsPerWorker is the fewest distinct lookup forms Rank gives a
// scoring goroutine of their own: an input needs at least twice this
// many to be scored on more than one goroutine.
const MinFormsPerWorker = minFormsPerWorker

// SetScoreFormHook installs f to be called with each distinct lookup form
// just before Rank scores it, on the goroutine scoring it (a scoring
// goroutine when the input is large enough for several, else the calling
// goroutine), and returns a func that removes it. A test forces a panic
// on a scoring goroutine by panicking in f. Not safe to call while a Rank
// is running.
func SetScoreFormHook(f func(form string)) (restore func()) {
	prev := testHookScoreForm
	testHookScoreForm = f
	return func() { testHookScoreForm = prev }
}

// WorkerPanicValue reports whether v, a value recovered from Rank, is a
// panic re-raised from a scoring goroutine, and if so returns the value
// that goroutine panicked with.
func WorkerPanicValue(v any) (any, bool) {
	p, ok := v.(*workerPanic)
	if !ok {
		return nil, false
	}
	return p.value, true
}
