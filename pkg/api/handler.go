package api

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/bigraft/bigraft/pkg/fsm"
	"github.com/bigraft/bigraft/pkg/proto"
	"github.com/bigraft/bigraft/pkg/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type KVHandler struct {
	proto.UnimplementedKVServiceServer
	node *raft.Node
}

func NewKVHandler(node *raft.Node) *KVHandler {
	return &KVHandler{node: node}
}

func (h *KVHandler) Get(ctx context.Context, req *proto.GetRequest) (*proto.GetResponse, error) {
	if err := h.node.Barrier(); err != nil {
		return nil, status.Error(codes.Internal, fmt.Sprintf("barrier failed: %v", err))
	}

	value, ok := h.node.KVStore().Get(req.Key)
	if !ok {
		return &proto.GetResponse{
			Key:   req.Key,
			Found: false,
		}, nil
	}

	return &proto.GetResponse{
		Key:   req.Key,
		Value: value,
		Found: true,
	}, nil
}

func (h *KVHandler) Put(ctx context.Context, req *proto.PutRequest) (*proto.PutResponse, error) {
	if !h.node.IsLeader() {
		return nil, status.Error(codes.FailedPrecondition, fmt.Sprintf("not leader, redirect to: %s", h.node.Leader()))
	}

	cmd := fsm.Command{
		Op:    "put",
		Key:   req.Key,
		Value: req.Value,
	}

	data, err := json.Marshal(cmd)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	if err := h.node.Apply(data); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &proto.PutResponse{Success: true}, nil
}

func (h *KVHandler) Delete(ctx context.Context, req *proto.DeleteRequest) (*proto.DeleteResponse, error) {
	if !h.node.IsLeader() {
		return nil, status.Error(codes.FailedPrecondition, fmt.Sprintf("not leader, redirect to: %s", h.node.Leader()))
	}

	cmd := fsm.Command{
		Op:  "delete",
		Key: req.Key,
	}

	data, err := json.Marshal(cmd)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	if err := h.node.Apply(data); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &proto.DeleteResponse{Success: true}, nil
}

type ClusterHandler struct {
	proto.UnimplementedClusterServiceServer
	node *raft.Node
}

func NewClusterHandler(node *raft.Node) *ClusterHandler {
	return &ClusterHandler{node: node}
}

func (h *ClusterHandler) Join(ctx context.Context, req *proto.JoinRequest) (*proto.JoinResponse, error) {
	if !h.node.IsLeader() {
		return nil, status.Error(codes.FailedPrecondition, fmt.Sprintf("not leader, redirect to: %s", h.node.Leader()))
	}

	if err := h.node.Join(req.NodeId, req.Address); err != nil {
		return &proto.JoinResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}

	return &proto.JoinResponse{
		Success: true,
		Message: "node joined successfully",
	}, nil
}

func (h *ClusterHandler) Leave(ctx context.Context, req *proto.LeaveRequest) (*proto.LeaveResponse, error) {
	if !h.node.IsLeader() {
		return nil, status.Error(codes.FailedPrecondition, fmt.Sprintf("not leader, redirect to: %s", h.node.Leader()))
	}

	if err := h.node.Leave(req.NodeId); err != nil {
		return &proto.LeaveResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}

	return &proto.LeaveResponse{
		Success: true,
		Message: "node left successfully",
	}, nil
}

func (h *ClusterHandler) Status(ctx context.Context, req *proto.StatusRequest) (*proto.StatusResponse, error) {
	return &proto.StatusResponse{
		NodeId:  h.node.Leader(),
		State:   h.node.State(),
		Leader:  h.node.Leader(),
		Peers:   h.node.Peers(),
	}, nil
}

func RegisterServices(grpcServer *grpc.Server, node *raft.Node) {
	proto.RegisterKVServiceServer(grpcServer, NewKVHandler(node))
	proto.RegisterClusterServiceServer(grpcServer, NewClusterHandler(node))
}
