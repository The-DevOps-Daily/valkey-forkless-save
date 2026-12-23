// loadgen sends writes to Valkey at a fixed rate (open loop) and records the
// latency of every request to a binary file.
//
// Each connection has its own schedule. Latency is measured from the time a
// request was scheduled, not from when it was sent, so a server stall counts
// against every request that should have gone out during it (no coordinated
// omission). The service time (from the actual send) is recorded too.
//
// Record format, little endian, 24 bytes:
//
//	int64 scheduled unix ns | int64 latency ns (from schedule) | int64 service ns (from send)
//
// A negative service time marks an error reply.
package main

import (
	"bufio"
	"encoding/binary"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type rec struct{ sched, lat, svc int64 }

func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "server address")
	rate := flag.Float64("rate", 20000, "total requests per second")
	conns := flag.Int("conns", 16, "connections")
	mode := flag.String("mode", "set", "set: SET key:<n> to a random key; lset: LSET list:<n> <random index>")
	keys := flag.Int("keys", 9000000, "number of keys (set) or lists (lset)")
	listLen := flag.Int("list-len", 500000, "elements per list (lset)")
	valSize := flag.Int("value-size", 64, "value size in bytes")
	out := flag.String("out", "lat.bin", "output file")
	seed := flag.Int64("seed", 20270101, "random seed")
	flag.Parse()

	var stop atomic.Bool
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() { <-sig; stop.Store(true) }()

	// One P per connection: a goroutine sleeping in nanosleep(2) holds its P
	// until the runtime takes it back, so with fewer Ps the other connections
	// fell behind schedule. The kernel schedules the threads on the client core.
	runtime.GOMAXPROCS(*conns + 1)
	interval := time.Duration(float64(*conns) / *rate * 1e9)
	start := time.Now().Add(200 * time.Millisecond)
	results := make([][]rec, *conns)
	var errs atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < *conns; i++ {
		c, err := net.Dial("tcp", *addr)
		if err != nil {
			fmt.Fprintln(os.Stderr, "dial:", err)
			os.Exit(1)
		}
		wg.Add(1)
		go func(i int, c net.Conn) {
			defer wg.Done()
			defer c.Close()
			rng := rand.New(rand.NewSource(*seed + int64(i)))
			r := bufio.NewReader(c)
			w := bufio.NewWriter(c)
			val := make([]byte, *valSize)
			next := start.Add(time.Duration(int64(interval) * int64(i) / int64(*conns)))
			buf := make([]rec, 0, 1<<20)
			for !stop.Load() {
				// time.Sleep rounds sub-millisecond waits up to about 1 ms on
				// Linux (the netpoller waits in whole ms), which showed up as
				// ~0.5 ms of client-side delay in every request. nanosleep(2)
				// is accurate to the 50 us timer slack.
				if d := time.Until(next); d > 0 {
					ts := syscall.NsecToTimespec(int64(d))
					syscall.Nanosleep(&ts, nil)
				}
				for j := range val {
					val[j] = 'a' + byte(rng.Intn(26))
				}
				var cmd []string
				if *mode == "lset" {
					cmd = []string{"LSET", "list:" + strconv.Itoa(rng.Intn(*keys)), strconv.Itoa(rng.Intn(*listLen)), string(val)}
				} else {
					cmd = []string{"SET", "key:" + strconv.Itoa(rng.Intn(*keys)), string(val)}
				}
				sent := time.Now()
				fmt.Fprintf(w, "*%d\r\n", len(cmd))
				for _, a := range cmd {
					fmt.Fprintf(w, "$%d\r\n%s\r\n", len(a), a)
				}
				if err := w.Flush(); err != nil {
					fmt.Fprintln(os.Stderr, "write:", err)
					errs.Add(1)
					return
				}
				line, err := r.ReadString('\n')
				done := time.Now()
				if err != nil {
					fmt.Fprintln(os.Stderr, "read:", err)
					errs.Add(1)
					return
				}
				svc := done.Sub(sent).Nanoseconds()
				if line[0] == '-' {
					errs.Add(1)
					svc = -1
				}
				buf = append(buf, rec{next.UnixNano(), done.Sub(next).Nanoseconds(), svc})
				next = next.Add(interval)
			}
			results[i] = buf
		}(i, c)
	}
	wg.Wait()

	f, err := os.Create(*out)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	n := 0
	for _, buf := range results {
		for _, x := range buf {
			binary.Write(bw, binary.LittleEndian, x)
			n++
		}
	}
	bw.Flush()
	f.Close()
	fmt.Printf("records=%d errors=%d\n", n, errs.Load())
	if errs.Load() > 0 {
		os.Exit(3)
	}
}
