// Command devredis runs an in-process Redis substitute (miniredis) for local
// development on machines without a Redis install. It is a convenience for
// `go run`, never part of a deployment: the integration suite and every
// container run against a real Redis server.
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/alicebob/miniredis/v2"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6379", "address to listen on")
	flag.Parse()

	m := miniredis.NewMiniRedis()
	if err := m.StartAddr(*addr); err != nil {
		log.Fatalf("start miniredis: %v", err)
	}
	defer m.Close()
	log.Printf("miniredis listening on %s (development only)", m.Addr())

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	log.Println("shutting down")
}
