package main

import (
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

func main() {
	const url   = "http://localhost:8080/api"
	const total = 20

	fmt.Println("=== Concurrent Goroutine Test (20 requests at once) ===")
	fmt.Printf("Firing %d requests simultaneously via goroutines + channel starting gun\n\n", total)

	// Shared client — all goroutines share one connection pool (same IP, one bucket)
	client := &http.Client{Timeout: 5 * time.Second}

	results := make([]int, total)
	var wg sync.WaitGroup
	ready := make(chan struct{}) // starting gun channel

	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-ready // all goroutines block here until the gun fires
			resp, err := client.Get(url)
			if err != nil {
				results[id] = 0
				return
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			results[id] = resp.StatusCode
		}(i)
	}

	time.Sleep(10 * time.Millisecond) // let all goroutines reach the gate
	close(ready)                       // fire — all 20 goroutines unblock at once
	wg.Wait()

	allowed, blocked := 0, 0
	for i, code := range results {
		marker := "✓ ALLOWED"
		if code == 429 {
			marker = "✗ BLOCKED"
			blocked++
		} else {
			allowed++
		}
		fmt.Printf("  goroutine-%02d: %s (%d)\n", i, marker, code)
	}

	fmt.Printf("\nResult: %d allowed, %d blocked\n", allowed, blocked)
	fmt.Printf("Expected: 5 allowed, 15 blocked (bucket capacity = 5)\n")
}
