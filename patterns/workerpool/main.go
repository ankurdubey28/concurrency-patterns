package main

import (
	"fmt"
	"sync"
	"time"
)

type Job struct {
	id      int
	payload string
}

type Result struct {
	id     int
	output string
	error  error
}

func main() {
	var wg sync.WaitGroup

	// number of jobs and workers
	jobNums := 20
	workerNums := 5

	// job and results channels
	jobs := make(chan Job, jobNums)
	results := make(chan Result, jobNums)

	// spin up workers
	for i := 0; i < workerNums; i++ {
		wg.Add(1)
		go worker(i, jobs, results, &wg)
	}

	// push jobs into queue
	for i := 0; i < jobNums; i++ {
		jobs <- Job{id: i, payload: fmt.Sprintf("Job with id: %d", i)}
	}

	// close jobs channel
	close(jobs)

	go func() {
		wg.Wait()
		close(results)
	}()

	// remember despite closing channel , we still can read from it
	for r := range results {
		fmt.Println(r.output)
	}
}

func worker(id int, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	for job := range jobs {
		// Simulate work being done
		time.Sleep(100 * time.Millisecond)

		result := Result{
			id:     job.id,
			output: fmt.Sprintf("Worker %d processed: %s", id, job.payload),
		}
		results <- result
	}
}
