package proxy

import (
	"sync"
	"testing"
)

func TestRecoverPanicSwallowsAndCleansUp(t *testing.T) {
	var got any
	cleaned := false

	func() {
		defer recoverPanic("test handler", func(r any) {
			got = r
			cleaned = true
		})
		panic("boom")
	}()

	if !cleaned || got != "boom" {
		t.Fatalf("panic not recovered properly: cleaned=%v got=%v", cleaned, got)
	}
}

func TestRecoverPanicNoPanic(t *testing.T) {
	cleaned := false
	func() {
		defer recoverPanic("test no panic", func(any) { cleaned = true })
	}()
	if cleaned {
		t.Fatal("cleanup should only run when a panic is recovered")
	}
}

func TestRecoverPanicInGoroutine(t *testing.T) {
	var wg sync.WaitGroup
	recovered := make(chan bool, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer recoverPanic("test goroutine", func(any) {
			recovered <- true
		})
		panic("goroutine boom")
	}()
	wg.Wait()
	select {
	case <-recovered:
	default:
		t.Fatal("panic in goroutine was not recovered")
	}
}
