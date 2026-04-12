package main

import (
	"fmt"
	"sync"
)

var wg sync.WaitGroup

func main() {
	done := make(chan any)
	defer close(done)

	// buffered channels
	cows := make(chan any, 10)
	pigs := make(chan any, 10)

	// make producers
	go func() {
		for {
			select {
			case <-done:
				return
			case cows <- "moo":
			}
		}
	}()

	go func() {
		for {
			select {
			case <-done:
				return
			case pigs <- "oink":
			}
		}
	}()

	// run consumers
	wg.Add(1)
	go consumeCows(done, cows)
	wg.Add(1)
	go consumePigs(done, pigs)

	wg.Wait()
}

func consumeCows(done <-chan any, cows <-chan any) {
	defer wg.Done()
	for cow := range orDone(done, cows) {
		// simulate complex logic
		fmt.Println(cow)
	}
}

func consumePigs(done <-chan any, cows <-chan any) {
	defer wg.Done()
	for cow := range orDone(done, cows) {
		// simulate complex logic
		fmt.Println(cow)
	}
}

func orDone(done <-chan any, c <-chan any) <-chan any {
	relayStream := make(chan any)

	go func() {
		defer close(relayStream)
		for {
			select {
			case <-done:
				return
			case v, ok := <-c:
				if !ok {
					fmt.Println("channel closed")
					return
				}
				select {
				case relayStream <- v:
				case <-done:
					return
				}
			}
		}
	}()
	return relayStream
}

//The core idea of orDone: it wraps any source channel into a "safe" relay that
//automatically stops when the done channel is closed — so consumers can use a
//simple for range loop without worrying about goroutine leaks.
