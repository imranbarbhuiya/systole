package main

import (
	"bufio"
	"strings"
	"testing"
)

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

func TestDamagedBody(t *testing.T) {
	o.N, o.Recovery, corrupt = 2, true, 0
	seen = make(map[int]bool)
	handleRaw([]byte("{\"id\":0,\x00"))
	handleRaw([]byte(`{"id":1}`))
	if corrupt != 1 || !seen[1] {
		t.Fatalf("corrupt %d, seen %v", corrupt, seen)
	}
	o.Recovery = false
	defer func() {
		if recover() == nil {
			t.Fatal("a damaged body passed outside the crash check")
		}
	}()
	handleRaw([]byte("\x00"))
}

func TestReadAnswer(t *testing.T) {
	in := bufio.NewReader(strings.NewReader(
		"HTTP/1.1 201 Created\r\ncontent-length: 2\r\n\r\n{}HTTP/1.1 503 Busy\r\nContent-Length: 4\r\n\r\nbusy"))
	if status, body := readAnswer(in); status != 201 || string(body) != "{}" {
		t.Fatalf("%d %q", status, body)
	}
	if status, body := readAnswer(in); status != 503 || string(body) != "busy" {
		t.Fatalf("%d %q", status, body)
	}
}
