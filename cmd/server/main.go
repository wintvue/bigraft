package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/bigraft/bigraft/internal/config"
	"github.com/bigraft/bigraft/pkg/api"
	"github.com/bigraft/bigraft/pkg/proto"
	bigraft "github.com/bigraft/bigraft/pkg/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "start":
		runStart(os.Args[2:])
	case "join":
		runJoin(os.Args[2:])
	default:
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  bigraft start [options]  - Start a new Raft node")
	fmt.Println("  bigraft join [options]    - Join an existing cluster")
	fmt.Println()
	fmt.Println("Commands:")
	fmt.Println("  start  --id <node-id> --addr <grpc-addr> --raft-addr <raft-addr> [--peers <p1,p2>]")
	fmt.Println("  join   --id <node-id> --addr <grpc-addr> --raft-addr <raft-addr> --leader <leader-addr>")
}

func runStart(args []string) {
	cfg := config.DefaultConfig()

	fs := flag.NewFlagSet("start", flag.ExitOnError)
	fs.StringVar(&cfg.NodeID, "id", "", "Node ID (required)")
	fs.StringVar(&cfg.BindAddr, "addr", ":50051", "gRPC bind address")
	fs.StringVar(&cfg.RaftAddr, "raft-addr", ":50052", "Raft transport address")
	fs.StringVar(&cfg.DataDir, "data-dir", "./data", "Data directory")

	fs.Parse(args)

	if cfg.NodeID == "" {
		fmt.Println("Error: --id is required")
		os.Exit(1)
	}

	if len(cfg.Peers) > 0 {
		fmt.Println("Warning: --peers flag is deprecated. Use 'join' command to add nodes.")
	}

	node, err := bigraft.NewNode(&cfg)
	if err != nil {
		fmt.Printf("Failed to create node: %v\n", err)
		os.Exit(1)
	}

	if err := node.Bootstrap(); err != nil {
		fmt.Printf("Failed to bootstrap cluster: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Node %s bootstrapped as leader\n", cfg.NodeID)

	apiServer := api.NewServer(cfg.BindAddr, node)
	if err := apiServer.Start(); err != nil {
		fmt.Printf("Failed to start API server: %v\n", err)
		os.Exit(1)
	}

	waitForShutdown(func() {
		apiServer.Stop()
		node.Shutdown()
	})
}

func runJoin(args []string) {
	cfg := config.DefaultConfig()
	var leaderAddr string

	fs := flag.NewFlagSet("join", flag.ExitOnError)
	fs.StringVar(&cfg.NodeID, "id", "", "Node ID (required)")
	fs.StringVar(&cfg.BindAddr, "addr", ":50051", "gRPC bind address")
	fs.StringVar(&cfg.RaftAddr, "raft-addr", ":50052", "Raft transport address")
	fs.StringVar(&cfg.DataDir, "data-dir", "./data", "Data directory")
	fs.StringVar(&leaderAddr, "leader", "", "Leader gRPC address (required)")

	fs.Parse(args)

	if cfg.NodeID == "" {
		fmt.Println("Error: --id is required")
		os.Exit(1)
	}

	if leaderAddr == "" {
		fmt.Println("Error: --leader is required")
		os.Exit(1)
	}

	node, err := bigraft.NewNode(&cfg)
	if err != nil {
		fmt.Printf("Failed to create node: %v\n", err)
		os.Exit(1)
	}

	conn, err := grpc.NewClient(leaderAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Printf("Failed to connect to leader: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()

	clusterClient := proto.NewClusterServiceClient(conn)

	_, err = clusterClient.Join(nil, &proto.JoinRequest{
		NodeId:  cfg.NodeID,
		Address: cfg.RaftAddr,
	})
	if err != nil {
		fmt.Printf("Failed to join cluster: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Node %s joined cluster via leader %s\n", cfg.NodeID, leaderAddr)

	apiServer := api.NewServer(cfg.BindAddr, node)
	if err := apiServer.Start(); err != nil {
		fmt.Printf("Failed to start API server: %v\n", err)
		os.Exit(1)
	}

	waitForShutdown(func() {
		apiServer.Stop()
		node.Shutdown()
	})
}

func waitForShutdown(cleanup func()) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	<-sigCh
	fmt.Println("\nShutting down...")
	cleanup()
}

func parsePeers(peers string) []string {
	if peers == "" {
		return nil
	}
	return strings.Split(peers, ",")
}
