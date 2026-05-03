package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"time"

	pb "distributed-task-orchestrator/internal/pb"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var nodes = []string{
	"localhost:50051",
	"localhost:50052",
	"localhost:50053",
}

func main() {
	addr := nodes[rand.Intn(len(nodes))]
	log.Printf("[Client] connecting to %s", addr)

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("[Client] dial error: %v", err)
	}
	defer conn.Close()

	client := pb.NewNodeServiceClient(conn)

	for i := 0; i < 3; i++ {
		taskID := uuid.New().String()
		payload := fmt.Sprintf("task-payload-%d", i)

		log.Printf("[Client] sending task %s payload=%s", taskID, payload)

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := client.SubmitTask(ctx, &pb.TaskRequest{
			TaskId:   taskID,
			TaskType: "COMPUTE",
			Payload:  payload,
			ClientId: "client-1",
		})
		cancel()

		if err != nil {
			log.Printf("[Client] error: %v", err)
			continue
		}

		log.Printf("[Client] response: status=%s result=%s executed_by=%d",
			resp.Status, resp.Result, resp.ExecutedBy)

		time.Sleep(500 * time.Millisecond)
	}
}
