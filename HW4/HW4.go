package main
// Run examples:
//   go run HW4.go -impl=lockfree -workers=32 -ops=100000 -workload=balanced
//   go run HW4.go -impl=twolock  -workers=32 -ops=100000 -workload=enq-heavy

import (
	"flag"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// -----------------------------------------------------------------------------
// Shared node structure
// -----------------------------------------------------------------------------
type Node struct {
	value interface{}
	next  atomic.Pointer[Node]
}

// -----------------------------------------------------------------------------
// Two-Lock Queue (based on OSTEP Figure 29.9)
// -----------------------------------------------------------------------------
type TwoLockQueue struct {
	head, tail *Node
	headLock   sync.Mutex
	tailLock   sync.Mutex
}

func NewTwoLockQueue() *TwoLockQueue {
	sentinel := &Node{}
	return &TwoLockQueue{head: sentinel, tail: sentinel}
}

func (q *TwoLockQueue) Enqueue(v interface{}) {
	n := &Node{value: v}
	q.tailLock.Lock()
	q.tail.next.Store(n)
	q.tail = n
	q.tailLock.Unlock()
}

func (q *TwoLockQueue) Dequeue() (interface{}, bool) {
	q.headLock.Lock()
	defer q.headLock.Unlock()

	next := q.head.next.Load()
	if next == nil {
		return nil, false // empty
	}
	val := next.value
	q.head = next
	return val, true
}

// -----------------------------------------------------------------------------
// Lock-Free Queue (Michael & Scott, 1996)
// -----------------------------------------------------------------------------
type LockFreeQueue struct {
	head, tail atomic.Pointer[Node]
}

func NewLockFreeQueue() *LockFreeQueue {
	sentinel := &Node{}
	q := &LockFreeQueue{}
	q.head.Store(sentinel)
	q.tail.Store(sentinel)
	return q
}

func (q *LockFreeQueue) Enqueue(v interface{}) {
	n := &Node{value: v}
	for {
		tail := q.tail.Load()
		next := tail.next.Load()

		if next == nil {
			// Try to link new node at tail.next
			if tail.next.CompareAndSwap(nil, n) {
				// Try to swing tail forward
				q.tail.CompareAndSwap(tail, n)
				return
			}
		} else {
			// Tail is behind, move it forward
			q.tail.CompareAndSwap(tail, next)
		}
		runtime.Gosched()
	}
}

func (q *LockFreeQueue) Dequeue() (interface{}, bool) {
	for {
		head := q.head.Load()
		tail := q.tail.Load()
		next := head.next.Load()

		if next == nil {
			return nil, false // empty
		}

		if head == tail {
			// Tail is behind, advance it
			q.tail.CompareAndSwap(tail, next)
			continue
		}

		val := next.value
		if q.head.CompareAndSwap(head, next) {
			return val, true
		}
		runtime.Gosched()
	}
}

// -----------------------------------------------------------------------------
// Benchmark Harness
// -----------------------------------------------------------------------------
var (
	implFlag = flag.String("impl", "lockfree", "queue type: lockfree or twolock")
	workers  = flag.Int("workers", 8, "number of concurrent goroutines")
	ops      = flag.Int("ops", 100000, "operations per worker")
	workload = flag.String("workload", "balanced", "workload: balanced, enq-heavy, deq-heavy, enq-only, deq-only")
)

type Queue interface {
	Enqueue(v interface{})
	Dequeue() (interface{}, bool)
}

func makeQueue(kind string) Queue {
	if kind == "twolock" {
		return NewTwoLockQueue()
	}
	return NewLockFreeQueue()
}

func worker(id int, q Queue, ops int, mode string, enqCount, deqCount *int64, wg *sync.WaitGroup) {
	defer wg.Done()

	for i := 0; i < ops; i++ {
		switch mode {
		case "balanced":
			if i%2 == 0 {
				q.Enqueue(i)
				atomic.AddInt64(enqCount, 1)
			} else {
				if _, ok := q.Dequeue(); ok {
					atomic.AddInt64(deqCount, 1)
				}
			}
		case "enq-heavy":
			if i%5 == 0 {
				if _, ok := q.Dequeue(); ok {
					atomic.AddInt64(deqCount, 1)
				}
			} else {
				q.Enqueue(i)
				atomic.AddInt64(enqCount, 1)
			}
		case "deq-heavy":
			if i%5 == 0 {
				q.Enqueue(i)
				atomic.AddInt64(enqCount, 1)
			} else {
				if _, ok := q.Dequeue(); ok {
					atomic.AddInt64(deqCount, 1)
				}
			}
		case "enq-only":
			q.Enqueue(i)
			atomic.AddInt64(enqCount, 1)
		case "deq-only":
			if _, ok := q.Dequeue(); ok {
				atomic.AddInt64(deqCount, 1)
			}
		}
	}
}

func main() {
	flag.Parse()
	runtime.GOMAXPROCS(runtime.NumCPU())

	q := makeQueue(*implFlag)

	// Pre-fill queue for deq-heavy tests
	for i := 0; i < 1000; i++ {
		q.Enqueue(i)
	}

	var wg sync.WaitGroup
	var enqCount, deqCount int64

	start := time.Now()
	wg.Add(*workers)
	for w := 0; w < *workers; w++ {
		go worker(w, q, *ops, *workload, &enqCount, &deqCount, &wg)
	}
	wg.Wait()
	elapsed := time.Since(start)

	total := enqCount + deqCount
	fmt.Printf("Implementation: %s | Workload: %s | Workers: %d | Ops/Worker: %d\n",
		*implFlag, *workload, *workers, *ops)
	fmt.Printf("Enq: %d | Deq: %d | Total: %d | Time: %.2fs | Throughput: %.2f ops/sec\n",
		enqCount, deqCount, total, elapsed.Seconds(), float64(total)/elapsed.Seconds())
}
