package main

// Set represents a set of comparable elements
type Set[T comparable] map[T]struct{}

// NewSet creates a new empty set
func NewSet[T comparable]() Set[T] {
	return make(Set[T])
}

// Add an element to the set
func (s Set[T]) Add(element T) {
	s[element] = struct{}{}
}

// Contains checks if an element is in the set
func (s Set[T]) Contains(element T) bool {
	_, exists := s[element]
	return exists
}

// Delete an element from the set
func (s Set[T]) Delete(element T) {
	delete(s, element)
}

// Cardinality returns the number of elements in the set
func (s Set[T]) Cardinality() int {
	return len(s)
}
