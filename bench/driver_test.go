package main

import "testing"

func TestRejectsDuplicate(t *testing.T) {
	o.N = 2
	seen = make(map[int]bool)
	handle(payload{ID: 0})
	defer func() {
		if recover() == nil {
			t.Fatal("a duplicate could hide a missing job")
		}
	}()
	handle(payload{ID: 0})
}
