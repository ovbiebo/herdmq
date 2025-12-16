package main

import (
	"fmt"
	"log"

	"github.com/ovbiebo/herdmq/internal/aol"
	"github.com/ovbiebo/herdmq/internal/broker"
	"github.com/ovbiebo/herdmq/internal/config"
	"github.com/ovbiebo/herdmq/internal/queue"
	"github.com/spf13/pflag"
)

var Version = "v0.0.0"

func main() {
	pflag.StringP("config", "c", "config.yaml", "Path to config file")
	pflag.IntP("port", "p", 8899, "Listen port")
	pflag.String("dataDir", "./tmp", "Data directory")
	pflag.Parse()

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Error loading config: %v", err.Error())
	}

	addr := fmt.Sprintf(":%v", cfg.Port)
	aolOpts := aol.Options{
		MaxSegBytes: cfg.AppendOnlyLog.MaxSegmentBytes,
	}
	lf := aol.DefaultFactory{
		Options: aolOpts,
	}
	pf := broker.DefaultPartitionFactory{
		AppendOnlyLogFactory:       &lf,
		CreateUnsafeByteSliceQueue: queue.NewUnsafeQueue[[]byte],
	}
	tf := broker.DefaultTopicFactory{
		Dir:              cfg.DataDir,
		PartitionFactory: &pf,
		CreateConsumers:  broker.NewConsumers,
	}

	server := broker.NewBroker(addr, &tf)
	if err := server.Start(cfg.Topics); err != nil {
		panic(err)
	}

	select {}
}
