package main

import (
	"bytes"
	"crypto/sha256"
	"io"
	"runtime"
	"testing"
	"time"

	"github.com/Rushi0070/distributedfilesystemgo/p2p"
)

func newTestServer(t *testing.T, listenAddr string, nodes ...string) *FileServer {
	t.Helper()
	tr := p2p.NewTCPTransport(p2p.TCPTransportOpts{
		ListenAddr:    listenAddr,
		HandshakeFunc: p2p.NOPHandshakeFunc,
		Decoder:       p2p.DefaultDecoder{},
	})
	s := NewFileServer(FileServerOpts{
		EncKey:            newEncryptionKey(),
		StorageRoot:       t.TempDir(),
		PathTransformFunc: CASPathTransformFunc,
		Transport:         tr,
		BootstrapNodes:    nodes,
	})
	tr.OnPeer = s.OnPeer
	return s
}

// Storing a 256 MB file must not allocate memory proportional to its size.
// The old Store tee'd the whole file into a bytes.Buffer (256+ MB allocated);
// the streaming Store allocates a few small buffers.
func TestStoreUsesConstantMemory(t *testing.T) {
	const size = 256 << 20
	s := newTestServer(t, "127.0.0.1:0")

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	if err := s.Store("bigfile", io.LimitReader(&patternReader{}, size)); err != nil {
		t.Fatal(err)
	}

	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	t.Logf("stored %d MB, total bytes allocated: %.2f MB", size>>20, float64(allocated)/(1<<20))

	if allocated > 4<<20 {
		t.Fatalf("Store allocated %d bytes for a %d byte file; expected constant memory", allocated, size)
	}
}

// End to end over real TCP: store a 64 MB file on s2, delete the local copy,
// fetch it back from s1 and compare SHA-256 hashes.
func TestReplicateAndFetchLargeFile(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping network test in -short mode")
	}
	const size = 64 << 20
	const key = "movie.mkv"

	s1 := newTestServer(t, "127.0.0.1:4011")
	s2 := newTestServer(t, "127.0.0.1:4012", "127.0.0.1:4011")
	go s1.Start()
	time.Sleep(200 * time.Millisecond)
	go s2.Start()
	time.Sleep(500 * time.Millisecond)
	defer s1.Stop()
	defer s2.Stop()

	sent := sha256.New()
	if err := s2.Store(key, io.TeeReader(io.LimitReader(&patternReader{}, size), sent)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)

	if err := s2.store.Delete(s2.ID, key); err != nil {
		t.Fatal(err)
	}
	if s2.store.Has(s2.ID, key) {
		t.Fatal("local copy should be gone")
	}

	r, err := s2.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	got := sha256.New()
	n, err := io.Copy(got, r)
	r.Close()
	if err != nil {
		t.Fatal(err)
	}

	if n != size {
		t.Fatalf("fetched %d bytes, want %d", n, size)
	}
	if !bytes.Equal(sent.Sum(nil), got.Sum(nil)) {
		t.Fatal("fetched file does not match the stored file")
	}
}
