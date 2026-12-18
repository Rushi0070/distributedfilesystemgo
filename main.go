package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"log"
	"strings"
	"time"

	"github.com/Rushi0070/distributedfilesystemgo/p2p"
)

func makeServer(listenAddr string, nodes ...string) *FileServer {
	tcptransportOpts := p2p.TCPTransportOpts{
		ListenAddr:    listenAddr,
		HandshakeFunc: p2p.NOPHandshakeFunc,
		Decoder:       p2p.DefaultDecoder{},
	}
	tcpTransport := p2p.NewTCPTransport(tcptransportOpts)

	fileServerOpts := FileServerOpts{
		EncKey:            newEncryptionKey(),
		StorageRoot:       storageRootFor(listenAddr),
		PathTransformFunc: CASPathTransformFunc,
		Transport:         tcpTransport,
		BootstrapNodes:    nodes,
	}

	s := NewFileServer(fileServerOpts)

	tcpTransport.OnPeer = s.OnPeer

	return s
}

// storageRootFor turns "127.0.0.1:3000" into "3000_network". The port alone
// keeps folder names valid on Windows, where ':' is not allowed in a path.
func storageRootFor(listenAddr string) string {
	port := listenAddr[strings.LastIndex(listenAddr, ":")+1:]
	return port + "_network"
}

func main() {
	sizeMB := flag.Int("mb", 0, "run the large-file demo with a generated file of this many MB (e.g. -mb 2048)")
	flag.Parse()

	// Three nodes on this machine. s3 bootstraps to s1 and s2.
	s1 := makeServer("127.0.0.1:3000")
	s2 := makeServer("127.0.0.1:7000")
	s3 := makeServer("127.0.0.1:5000", "127.0.0.1:3000", "127.0.0.1:7000")

	go func() { log.Fatal(s1.Start()) }()
	time.Sleep(500 * time.Millisecond)
	go func() { log.Fatal(s2.Start()) }()

	time.Sleep(2 * time.Second)

	go s3.Start()
	time.Sleep(2 * time.Second)

	if *sizeMB > 0 {
		largeFileDemo(s3, int64(*sizeMB)<<20)
		return
	}

	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("picture_%d.png", i)
		data := bytes.NewReader([]byte("my big data file here!"))
		if err := s3.Store(key, data); err != nil {
			log.Fatal(err)
		}

		if err := s3.store.Delete(s3.ID, key); err != nil {
			log.Fatal(err)
		}

		r, err := s3.Get(key)
		if err != nil {
			log.Fatal(err)
		}

		b, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			log.Fatal(err)
		}

		fmt.Println(string(b))
	}
}
