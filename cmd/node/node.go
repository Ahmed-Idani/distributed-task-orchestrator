package main

import (
	"context"
	"log"
	"sync"
	"time"

	"distributed-task-orchestrator/internal/lamport"
	pb "distributed-task-orchestrator/internal/pb"
)

type Node struct {
	pb.UnimplementedNodeServiceServer

	id   int32
	port int

	clock *lamport.Clock

	mu            sync.RWMutex
	currentLeader int32
	currentTerm   int32
	peers         []Peer
	lastHeartbeat time.Time

	doneTasks map[string]string
}

func newNode(id int32, port int) *Node {
	return &Node{
		id:            id,
		port:          port,
		clock:         &lamport.Clock{},
		currentLeader: -1,
		currentTerm:   0,
		peers:         buildPeers(id),
		lastHeartbeat: time.Now(),
		doneTasks:     make(map[string]string),
	}
}

func (n *Node) isLeader() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.currentLeader == n.id
}

func (n *Node) SubmitTask(ctx context.Context, req *pb.TaskRequest) (*pb.TaskResponse, error) {
	log.Printf("[Node %d] SubmitTask: task_id=%s type=%s", n.id, req.TaskId, req.TaskType)

	if n.isLeader() {
		return n.executeTask(ctx, req.TaskId, req.TaskType, req.Payload)
	}

	leaderAddr, err := n.leaderAddr()
	if err != nil {
		return &pb.TaskResponse{TaskId: req.TaskId, Status: pb.TaskStatus_FAILED}, err
	}

	conn, client, err := dial(leaderAddr)
	if err != nil {
		return &pb.TaskResponse{TaskId: req.TaskId, Status: pb.TaskStatus_FAILED}, err
	}
	defer conn.Close()

	ts := n.clock.Tick()
	resp, err := client.ForwardTask(ctx, &pb.ForwardRequest{
		TaskId:     req.TaskId,
		TaskType:   req.TaskType,
		Payload:    req.Payload,
		ClientId:   req.ClientId,
		LamportTs:  ts,
		OriginNode: n.id,
	})
	if err != nil {
		return &pb.TaskResponse{TaskId: req.TaskId, Status: pb.TaskStatus_FAILED}, err
	}
	return resp, nil
}

func (n *Node) ForwardTask(ctx context.Context, req *pb.ForwardRequest) (*pb.TaskResponse, error) {
	n.clock.Update(req.LamportTs)
	log.Printf("[Node %d] ForwardTask: task_id=%s from Node %d", n.id, req.TaskId, req.OriginNode)

	if !n.isLeader() {
		n.mu.RLock()
		lid := n.currentLeader
		n.mu.RUnlock()
		return &pb.TaskResponse{
			TaskId:   req.TaskId,
			Status:   pb.TaskStatus_REDIRECT,
			LeaderId: lid,
		}, nil
	}

	return n.executeTask(ctx, req.TaskId, req.TaskType, req.Payload)
}

func (n *Node) Heartbeat(ctx context.Context, req *pb.HeartbeatMsg) (*pb.HeartbeatAck, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		log.Printf("[Node %d] rejected stale heartbeat from Node %d (term %d < current %d)",
			n.id, req.LeaderId, req.Term, n.currentTerm)
		return &pb.HeartbeatAck{NodeId: n.id, Ok: false}, nil
	}

	n.currentLeader = req.LeaderId
	n.currentTerm = req.Term
	n.lastHeartbeat = time.Now()

	log.Printf("[Node %d] heartbeat ok — leader=%d term=%d", n.id, req.LeaderId, req.Term)
	return &pb.HeartbeatAck{NodeId: n.id, Ok: true}, nil
}

func (n *Node) AnnounceLeader(ctx context.Context, req *pb.LeaderMsg) (*pb.Ack, error) {
	n.clock.Update(req.LamportTs)

	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		log.Printf("[Node %d] rejected stale AnnounceLeader from Node %d (term %d < current %d)",
			n.id, req.NewLeaderId, req.Term, n.currentTerm)
		return &pb.Ack{Ok: false}, nil
	}

	n.currentLeader = req.NewLeaderId
	n.currentTerm = req.Term
	n.lastHeartbeat = time.Now()

	log.Printf("[Node %d] accepted Node %d as leader (term %d)", n.id, req.NewLeaderId, req.Term)
	return &pb.Ack{Ok: true}, nil
}

func (n *Node) MutexRequest(ctx context.Context, req *pb.MutexReq) (*pb.MutexReply, error) {
	n.clock.Update(req.LamportTs)
	log.Printf("[Node %d] MutexRequest from Node %d task=%s ticket=(L=%d,id=%d)",
		n.id, req.NodeId, req.TaskId, req.LamportTs, req.NodeId)

	return &pb.MutexReply{
		NodeId:    n.id,
		Granted:   true,
		LamportTs: n.clock.Tick(),
	}, nil
}

func (n *Node) MutexRelease(ctx context.Context, req *pb.MutexRel) (*pb.Ack, error) {
	n.clock.Update(req.LamportTs)
	log.Printf("[Node %d] MutexRelease from Node %d task=%s (L=%d)",
		n.id, req.NodeId, req.TaskId, req.LamportTs)
	return &pb.Ack{Ok: true}, nil
}
