package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
)

func main() {
	var wg sync.WaitGroup

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wg.Add(3)
	go func1(ctx, &wg)
	go func2(ctx, &wg)
	go func3(ctx, &wg)

	wg.Wait()
}

func func1(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	out := generator(ctx, func() int { return rand.Intn(1000) })
	for v := range out {
		fmt.Println("func1:", v)
	}
}

func func2(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	out := generator(ctx, func() int { return rand.Intn(1000) })
	for v := range out {
		fmt.Println("func2:", v)
	}
}

func func3(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	out := generator(ctx, func() int { return rand.Intn(1000) })
	for v := range out {
		fmt.Println("func3:", v)
	}
}

func generator(ctx context.Context, fn func() int) <-chan int {
	out := make(chan int)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case out <- fn():
			}
		}
	}()
	return out
}
