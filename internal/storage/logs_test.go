package storage

import (
	"fmt"
	"testing"
)

func TestLogStore_RingBuffer(t *testing.T) {
	ls := NewLogStore("")
	defer ls.Close()

	for i := 1; i <= 110; i++ {
		ls.Add(fmt.Sprintf("msg-%d", i), "info", "system", "")
	}

	list := ls.List()
	if len(list) != 100 {
		t.Fatalf("expected ring buffer capped at 100 entries, got %d", len(list))
	}
	if list[0].Message != "msg-110" {
		t.Errorf("expected newest entry msg-110 first, got %s", list[0].Message)
	}
}
