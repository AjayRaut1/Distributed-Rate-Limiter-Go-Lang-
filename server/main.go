package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"rate-limiter/limiter"
)

var rl *limiter.RateLimiter

func handleRequest(w http.ResponseWriter, r *http.Request) {
	// Strip port — rate limit by IP only, not IP:port
	// Without this, every new connection gets its own bucket (wrong!)
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		ip = r.RemoteAddr // fallback
	}

	allowed, err := rl.Allow(context.Background(), ip)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	if !allowed {
		w.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprintf(w, "rate limit exceeded — bucket empty\n")
		return
	}

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "request allowed\n")
}

func main() {
	// Token bucket: capacity=5, refill 1 token every 500ms (steady-state = 2 req/s)
	rl = limiter.NewRateLimiter("localhost:6379", 5, 500*time.Millisecond)
	defer rl.Close()

	http.HandleFunc("/api", handleRequest)

	fmt.Println("Server running on http://localhost:8080")
	fmt.Println("Rate limit: bucket capacity=5, refill 1 token/500ms")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
