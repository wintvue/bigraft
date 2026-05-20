package api

import (
	"fmt"
	"net"

	"github.com/bigraft/bigraft/pkg/raft"
	"google.golang.org/grpc"
)

type Server struct {
	grpcServer *grpc.Server
	node       *raft.Node
	addr       string
}

func NewServer(addr string, node *raft.Node) *Server {
	return &Server{
		grpcServer: grpc.NewServer(),
		node:       node,
		addr:       addr,
	}
}

func (s *Server) Start() error {
	RegisterServices(s.grpcServer, s.node)

	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %v", s.addr, err)
	}

	fmt.Printf("gRPC server listening on %s\n", s.addr)

	go func() {
		if err := s.grpcServer.Serve(lis); err != nil {
			fmt.Printf("gRPC server error: %v\n", err)
		}
	}()

	return nil
}

func (s *Server) Stop() {
	s.grpcServer.GracefulStop()
}
