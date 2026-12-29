package main

import (
	"context"
	"fmt"
	"github.com/mbisenic7/Breakwater"
	"log"
	"sync"
	"time"
)

func main() {
	const clients = 100
	gate := make(chan struct{})
	c, err := breakwater.New(breakwater.Config{Capacity: 16, MaxLoads: 4, TTL: time.Minute, Timeout: 10 * time.Second}, func(ctx context.Context, key string) (string, error) {
		select {
		case <-gate:
			return "2–1", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	})
	if err != nil {
		log.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			score, _, err := c.Get(context.Background(), "score:42")
			if err != nil || score != "2–1" {
				log.Fatal("load failed")
			}
		}()
	}
	deadline := time.Now().Add(5 * time.Second)
	for c.Stats().Joins < clients-1 {
		if time.Now().After(deadline) {
			log.Fatal("waiters did not reach barrier")
		}
		time.Sleep(time.Millisecond)
	}
	close(gate)
	wg.Wait()
	v, source, _ := c.Get(context.Background(), "score:42")
	fmt.Printf("%d clients, %d upstream call, %d joined\n", clients, c.Stats().Loads, c.Stats().Joins)
	fmt.Printf("Next read returned %s (%s)\n", v, source)
}
