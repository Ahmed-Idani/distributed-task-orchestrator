package main

import (
	"fmt"
	"log"
	"net"

	pb "distributed-task-orchestrator/internal/pb"

	"google.golang.org/grpc"
)

func main() {
	id, port := parseFlags()

	node := newNode(id, port)

	log.Printf("[Node %d] starting", node.id)
	log.Printf("[Node %d] peers: %v", node.id, node.peers)
	log.Printf("[Node %d] leader=unknown term=0", node.id)

	go node.runHeartbeatSender()
	go node.runTimeoutDetector()

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		log.Fatalf("[Node %d] listen error: %v", node.id, err)
	}

	grpcSrv := grpc.NewServer()
	pb.RegisterNodeServiceServer(grpcSrv, node)

	log.Printf("[Node %d] gRPC ready on :%d", node.id, port)
	if err := grpcSrv.Serve(lis); err != nil {
		log.Fatalf("[Node %d] serve error: %v", node.id, err)
	}
}
