package main

import (
	"context"
	"fmt"
	"log"
	"strings"

	pb "distributed-task-orchestrator/internal/pb"
)

func (n *Node) executeTask(ctx context.Context, taskID, taskType, payload string) (*pb.TaskResponse, error) {
	n.mu.RLock()
	result, done := n.doneTasks[taskID]
	n.mu.RUnlock()

	if done {
		log.Printf("[Node %d] task %s already executed — returning cached result", n.id, taskID)
		return &pb.TaskResponse{
			TaskId:     taskID,
			Result:     result,
			ExecutedBy: n.id,
			LamportTs:  n.clock.Tick(),
			Status:     pb.TaskStatus_SUCCESS,
		}, nil
	}

	n.acquireMutex(taskID)
	defer n.releaseMutex(taskID)

	// re-check after acquiring mutex (another node may have executed it)
	n.mu.RLock()
	result, done = n.doneTasks[taskID]
	n.mu.RUnlock()
	if done {
		log.Printf("[Node %d] task %s executed by peer while waiting for mutex", n.id, taskID)
		return &pb.TaskResponse{
			TaskId:     taskID,
			Result:     result,
			ExecutedBy: n.id,
			LamportTs:  n.clock.Tick(),
			Status:     pb.TaskStatus_SUCCESS,
		}, nil
	}

	log.Printf("[Node %d] executing task %s type=%s", n.id, taskID, taskType)
	result = compute(taskType, payload)

	n.mu.Lock()
	n.doneTasks[taskID] = result
	n.mu.Unlock()

	ts := n.clock.Tick()
	log.Printf("[Node %d] task %s done — result=%s (L=%d)", n.id, taskID, result, ts)

	return &pb.TaskResponse{
		TaskId:     taskID,
		Result:     result,
		ExecutedBy: n.id,
		LamportTs:  ts,
		Status:     pb.TaskStatus_SUCCESS,
	}, nil
}

func compute(taskType, payload string) string {
	switch strings.ToUpper(taskType) {
	case "COMPUTE":
		return fmt.Sprintf("COMPUTED(%s)", strings.ToUpper(payload))
	case "MESSAGE":
		return fmt.Sprintf("MSG_RECEIVED(%s)", payload)
	case "STORE":
		return fmt.Sprintf("STORED(%s)", payload)
	default:
		return fmt.Sprintf("UNKNOWN_TYPE(%s)", payload)
	}
}
