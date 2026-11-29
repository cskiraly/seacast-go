package stream

// Ends is the number of peers whose link endings the binding counts.
func (b *Binding) Ends() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.ends)
}
