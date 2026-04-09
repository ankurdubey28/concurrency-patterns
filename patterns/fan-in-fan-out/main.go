package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
)

func main() {
	done := make(chan int)
	defer close(done)

	randomNumFetcher := func() int { return rand.Intn(500000000) }
	randIntStream := repeatFunc(done, randomNumFetcher)
	//primeStream := primeFinder(done, randIntStream)

	// naive way
	//for r := range take(done, primeStream, 10) {
	//	fmt.Println(r)
	//}

	// fan out
	CPUCount := runtime.NumCPU()
	primeFinderChannels := make([]<-chan int, CPUCount)

	for i := 0; i < CPUCount; i++ {
		primeFinderChannels[i] = primeFinder(done, randIntStream)
	}

	// fan-in
	for fannedInstream := range take(done, fanIn(primeFinderChannels, done), 10) {
		fmt.Println(fannedInstream)
	}
}

// generators - generate a stream  of data(infinite) on a channel
func repeatFunc[T any, k any](done <-chan k, fn func() T) <-chan T {
	stream := make(chan T)

	// go says to runtime to schedule this to run this separately
	// control resumes immediately and next set of instruction is executed.
	go func() {
		defer close(stream)
		for {
			select {
			case <-done:
				return
			case stream <- fn():
			}
		}
	}()
	return stream
}

// pipelines - data outputted from one stage acts as input to other stage
func take[T any, K any](done <-chan K, stream <-chan T, n int) <-chan T {
	taken := make(chan T)

	go func() {
		defer close(taken)
		for i := 0; i < n; i++ { // take only n values
			select {
			case <-done:
				return
			case taken <- <-stream:
			}
		}

	}()
	return taken
}

func primeFinder(done <-chan int, randIntStream <-chan int) <-chan int {
	// this function is inherently slow
	isPrime := func(randomInt int) bool {
		for i := 2; i < randomInt; i++ {
			if randomInt%i == 0 {
				return false
			}
		}
		return true
	}

	primes := make(chan int)

	go func() {
		defer close(primes)
		for {
			select {
			case <-done:
				return
			case randomInt := <-randIntStream:
				if isPrime(randomInt) {
					primes <- randomInt
				}
			}
		}
	}()
	return primes
}

func fanIn[T any](channels []<-chan T, done <-chan int) <-chan T {
	var wg sync.WaitGroup
	fannedInstream := make(chan T)

	transfer := func(c <-chan T) {
		defer wg.Done()
		for i := range c {
			select {
			case <-done:
				return
			case fannedInstream <- i:
			}
		}
	}
	for _, c := range channels {
		wg.Add(1)
		go transfer(c)
	}
	go func() {
		wg.Wait()
		close(fannedInstream)
	}()
	return fannedInstream
}
