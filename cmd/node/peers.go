package main

import (
	"fmt"
	"os"

	pb "distributed-task-orchestrator/internal/pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Peer struct {
	ID   int32
	Addr string
}

func getAddr(id int32) string {
	envKey := fmt.Sprintf("NODE%d_ADDR", id)
	if val := os.Getenv(envKey); val != "" {
		return val
	}
	defaults := map[int32]string{
		1: "localhost:50051",
		2: "localhost:50052",
		3: "localhost:50053",
	}
	return defaults[id]
}

var clusterAddrs = map[int32]string{
	1: getAddr(1),
	2: getAddr(2),
	3: getAddr(3),
}

func buildPeers(selfID int32) []Peer {
	peers := make([]Peer, 0, len(clusterAddrs)-1)
	for id, addr := range clusterAddrs {
		if id != selfID {
			peers = append(peers, Peer{ID: id, Addr: addr})
		}
	}
	return peers
}

func (n *Node) leaderAddr() (string, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.currentLeader == -1 {
		return "", fmt.Errorf("leader unknown")
	}
	addr, ok := clusterAddrs[n.currentLeader]
	if !ok {
		return "", fmt.Errorf("no address for leader %d", n.currentLeader)
	}
	return addr, nil
}

func dial(addr string) (*grpc.ClientConn, pb.NodeServiceClient, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}
	return conn, pb.NewNodeServiceClient(conn), nil
}
