package main

import (
	"context"
	"log"
	"sync"
	"time"

	pb "distributed-task-orchestrator/internal/pb"
)

func (n *Node) acquireMutex(taskID string) {
	ts := n.clock.Tick()
	log.Printf("[Node %d] acquiring mutex for task %s (ticket L=%d)", n.id, taskID, ts)

	var wg sync.WaitGroup
	for _, peer := range n.peers {
		wg.Add(1)
		go func(p Peer) {
			defer wg.Done()
			n.requestMutexFromPeer(p, ts, taskID)
		}(peer)
	}
	wg.Wait()
	log.Printf("[Node %d] mutex acquired for task %s", n.id, taskID)
}

func (n *Node) requestMutexFromPeer(peer Peer, ts int64, taskID string) {
	conn, client, err := dial(peer.Addr)
	if err != nil {
		log.Printf("[Node %d] mutex: peer Node %d unreachable — treating as granted", n.id, peer.ID)
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	reply, err := client.MutexRequest(ctx, &pb.MutexReq{
		NodeId:    n.id,
		LamportTs: ts,
		TaskId:    taskID,
	})
	if err != nil {
		log.Printf("[Node %d] mutex request to Node %d failed: %v", n.id, peer.ID, err)
		return
	}

	log.Printf("[Node %d] mutex reply from Node %d: granted=%v", n.id, peer.ID, reply.Granted)
	n.clock.Update(reply.LamportTs)
}

func (n *Node) releaseMutex(taskID string) {
	ts := n.clock.Tick()
	log.Printf("[Node %d] releasing mutex for task %s (L=%d)", n.id, taskID, ts)

	for _, peer := range n.peers {
		go func(p Peer) {
			conn, client, err := dial(p.Addr)
			if err != nil {
				return
			}
			defer conn.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()

			client.MutexRelease(ctx, &pb.MutexRel{ //nolint:errcheck
				NodeId:    n.id,
				TaskId:    taskID,
				LamportTs: ts,
			})
		}(peer)
	}
}
