package main

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"time"

	"golang.org/x/sys/windows"
)

const (
	numBench        = 10000000
	dataPipe = `\\.\pipe\data`
	ackPipe  = `\\.\pipe\ack`
)


func goroutineProducer(ch chan<- int) {
	for i := 1; i <= numBench; i++ {
		ch <- i
	}
	close(ch)
}

func goroutineConsumer(ch <-chan int) {
	for range ch {
	}
}

func runGoroutineVersion() {
	ch := make(chan int, 100)
	start := time.Now()
	go goroutineProducer(ch)
	goroutineConsumer(ch)
	elapsed := time.Since(start)
	fmt.Printf("Goroutine-based producer-consumer took %s for %d items\n", elapsed, numBench)
}


func producer() {
	time.Sleep(200 * time.Millisecond)

	dataW, err := os.OpenFile(dataPipe, os.O_WRONLY, 0600)
	if err != nil {
		panic(err)
	}
	defer dataW.Close()

	ackR, err := os.OpenFile(ackPipe, os.O_RDONLY, 0600)
	if err != nil {
		panic(err)
	}
	defer ackR.Close()

	dataWriter := bufio.NewWriter(dataW)
	ackScanner := bufio.NewScanner(ackR)

	start := time.Now()
	for i := 1; i <= numBench; i++ {
		fmt.Fprintf(dataWriter, "%d\n", i)
		dataWriter.Flush()
		ackScanner.Scan()
	}
	elapsed := time.Since(start)
	fmt.Printf("Process-based producer-consumer took %s for %d items\n", elapsed, numBench)
}

func consumer() {
    dataHandle, err := windows.CreateNamedPipe(
        windows.StringToUTF16Ptr(dataPipe),
        windows.PIPE_ACCESS_INBOUND,
        windows.PIPE_TYPE_BYTE|windows.PIPE_WAIT,
        1, 0, 0, 0, nil,
    )
    if err != nil {
        panic(err)
    }
    defer windows.CloseHandle(dataHandle)

    ackHandle, err := windows.CreateNamedPipe(
        windows.StringToUTF16Ptr(ackPipe),
        windows.PIPE_ACCESS_OUTBOUND,
        windows.PIPE_TYPE_BYTE|windows.PIPE_WAIT,
        1, 0, 0, 0, nil,
    )
    if err != nil {
        panic(err)
    }
    defer windows.CloseHandle(ackHandle)

    connect := func(h windows.Handle) {
        err := windows.ConnectNamedPipe(h, nil)
        if err != nil && err != windows.ERROR_PIPE_CONNECTED {
            panic(err)
        }
    }

    connect(dataHandle)
    connect(ackHandle)

    dataFile := os.NewFile(uintptr(dataHandle), "dataPipe")
    ackFile := os.NewFile(uintptr(ackHandle), "ackPipe")
    defer dataFile.Close()
    defer ackFile.Close()

    scanner := bufio.NewScanner(dataFile)
    writer := bufio.NewWriter(ackFile)

    for i := 0; i < numBench; i++ {
        scanner.Scan()
        fmt.Fprintln(writer, "ok")
        writer.Flush()
    }
}


func runProcessVersion() {
	if len(os.Args) > 2 && os.Args[2] == "consumer" {
		consumer()
		return
	}

	cmd := exec.Command(os.Args[0], "process", "consumer")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		panic(err)
	}

	producer()
	cmd.Wait()
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage: go run main.go [goroutine|process]")
		return
	}

	switch os.Args[1] {
	case "goroutine":
		runGoroutineVersion()
	case "process":
		runProcessVersion()
	default:
		fmt.Println("Unknown mode:", os.Args[1])
	}
}
