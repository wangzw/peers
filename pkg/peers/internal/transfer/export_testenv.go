//go:build peers_testenv

package transfer

// BlockPublicationForTest makes every publication run f before it starts. It
// exists for tests of packages that use the engine.
func BlockPublicationForTest(f func()) {
	beforePartFinish = f
}

// EngineClosingForTest reports whether the engine has begun closing.
func EngineClosingForTest(e *Engine) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.closed
}
