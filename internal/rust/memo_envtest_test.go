//go:build envtest

package rust

// size is how many instances are remembered.
func (m *memo) size() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.m)
}
