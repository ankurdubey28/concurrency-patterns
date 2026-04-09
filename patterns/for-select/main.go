package main

import (
	"fmt"
	"time"
)

func main() {
	//bufferedChan := make(chan string, 3)
	//chars := []string{"a", "b", "c"}
	//
	//for _, s := range chars {
	//	select {
	//	case bufferedChan <- s:
	//	}
	//}
	//close(bufferedChan) // closing a chan means no long data will be sent to it , but the chan itself can be read from
	//
	//for res := range bufferedChan {
	//	fmt.Println(res)
	//}

	// infinitely running go routine : solved via done channel
	// infinitely running go routines could be causing constraints on resources , thus they are leaking go routines

	done := make(chan bool)
	go func(done <-chan bool) {
		for {
			select {
			case <-done:
				return
			default:
				fmt.Print(">>>DOING WORK")
			}
		}
	}(done)

	time.Sleep(time.Second * 5)
	
	close(done)
}
