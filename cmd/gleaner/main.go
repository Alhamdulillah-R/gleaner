package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/Alhamdulillah-R/gleaner/agent"
	"github.com/Alhamdulillah-R/gleaner/brain"
	"github.com/Alhamdulillah-R/gleaner/gateway"

	_ "github.com/Alhamdulillah-R/gleaner/cloud/alicloud"
	_ "github.com/Alhamdulillah-R/gleaner/cloud/local"
	_ "github.com/Alhamdulillah-R/gleaner/optimizer/cost"
	_ "github.com/Alhamdulillah-R/gleaner/workload/container"
	_ "github.com/Alhamdulillah-R/gleaner/workload/process"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "brain":
		err = runBrain(ctx, os.Args[2:])
	case "gateway":
		err = runGateway(ctx, os.Args[2:])
	case "agent":
		err = runAgent(ctx, os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}

	if err != nil {
		log.Printf("[Error] %v", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  gleaner brain   -config brain.json
  gleaner gateway -config gateway.json
  gleaner agent   -driver <cloud driver>`)
}

func runBrain(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("brain", flag.ExitOnError)
	configPath := fs.String("config", "brain.json", "brain config file")
	err := fs.Parse(args)
	if err != nil {
		return err
	}

	cfg, err := brain.LoadConfig(*configPath)
	if err != nil {
		return err
	}

	b, err := brain.New(ctx, cfg)
	if err != nil {
		return err
	}
	return b.Run(ctx)
}

func runGateway(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("gateway", flag.ExitOnError)
	configPath := fs.String("config", "gateway.json", "gateway config file")
	err := fs.Parse(args)
	if err != nil {
		return err
	}

	cfg, err := gateway.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	return gateway.New(cfg).Run(ctx)
}

func runAgent(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("agent", flag.ExitOnError)
	driver := fs.String("driver", "", "cloud driver this instance runs on")
	err := fs.Parse(args)
	if err != nil {
		return err
	}
	if *driver == "" {
		return fmt.Errorf("agent: -driver is required")
	}
	return agent.Run(ctx, *driver)
}
