package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"log"
	"runtime"
	"time"
)

// patternReader is an endless, deterministic byte stream that never
// allocates. It stands in for a huge file without needing one on disk.
type patternReader struct{ state byte }

func (p *patternReader) Read(b []byte) (int, error) {
	for i := range b {
		p.state = p.state*31 + 7
		b[i] = p.state
	}
	return len(b), nil
}

// heapSampler records the peak heap usage while a demo runs.
type heapSampler struct {
	stop chan struct{}
	done chan uint64
}

func startHeapSampler() *heapSampler {
	h := &heapSampler{stop: make(chan struct{}), done: make(chan uint64)}
	go func() {
		var peak uint64
		var m runtime.MemStats
		t := time.NewTicker(20 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-h.stop:
				h.done <- peak
				return
			case <-t.C:
				runtime.ReadMemStats(&m)
				if m.HeapInuse > peak {
					peak = m.HeapInuse
				}
			}
		}
	}()
	return h
}

func (h *heapSampler) Peak() uint64 {
	close(h.stop)
	return <-h.done
}

// largeFileDemo stores a generated file of the given size on s, replicates it
// to s's peers, deletes the local copy, fetches it back from the network and
// checks the SHA-256 matches, while reporting the peak heap usage.
func largeFileDemo(s *FileServer, size int64) {
	const key = "bigfile.bin"
	mb := float64(size) / (1 << 20)

	sampler := startHeapSampler()
	start := time.Now()

	sent := sha256.New()
	if err := s.Store(key, io.TeeReader(io.LimitReader(&patternReader{}, size), sent)); err != nil {
		log.Fatal(err)
	}
	storeTime := time.Since(start)

	time.Sleep(2 * time.Second) // let peers finish writing their replicas

	if err := s.store.Delete(s.ID, key); err != nil {
		log.Fatal(err)
	}

	start = time.Now()
	r, err := s.Get(key)
	if err != nil {
		log.Fatal(err)
	}
	received := sha256.New()
	n, err := io.Copy(received, r)
	r.Close()
	if err != nil {
		log.Fatal(err)
	}
	getTime := time.Since(start)

	peak := sampler.Peak()

	fmt.Println()
	fmt.Println("================ large-file demo ================")
	fmt.Printf("file size           : %.0f MB\n", mb)
	fmt.Printf("store + replicate   : %v\n", storeTime.Round(time.Millisecond))
	fmt.Printf("fetch back + decrypt: %v (%d bytes)\n", getTime.Round(time.Millisecond), n)
	fmt.Printf("SHA-256 match       : %v\n", bytes.Equal(sent.Sum(nil), received.Sum(nil)))
	fmt.Printf("peak heap in use    : %.1f MB  (for a %.0f MB file)\n", float64(peak)/(1<<20), mb)
	fmt.Println("=================================================")
}
