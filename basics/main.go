package main

import (
	"fmt"
)

func main() {
	//go someFunc("5") // fork child thread
	//fmt.Println("hi")
	//
	//time.Sleep(2)

	myChan := make(chan string)
	anotherChan := make(chan string)

	go func() {
		myChan <- "data"
	}()

	go func() {
		anotherChan <- "cow"
	}()

	select {
	case msgFromMyChan := <-myChan:
		fmt.Println(msgFromMyChan)
	case msgFromAnotherChan := <-anotherChan:
		fmt.Println(msgFromAnotherChan)
	}

}

func someFunc(num string) {
	fmt.Println(num)
}
