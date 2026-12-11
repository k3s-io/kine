// Command db-size checks the size reported by a running Kine endpoint.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: db-size ENDPOINT")
	}
	endpoint := os.Args[1]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{endpoint}, Context: ctx})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	status, err := client.Status(ctx, endpoint)
	if err != nil {
		log.Fatalf("Status(%s): %v", endpoint, err)
	}
	fmt.Printf("Kine database size: %d bytes\n", status.DbSize)
}
