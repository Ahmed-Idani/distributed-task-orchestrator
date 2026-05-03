package main

import (
	"context"
	"log"
	"time"

	pb "distributed-task-orchestrator/internal/pb"
)

const (
	heartbeatInterval = 150 * time.Millisecond
	heartbeatTimeout  = 450 * time.Millisecond
)

func (n *Node) runHeartbeatSender() {
	log.Printf("[Node %d] heartbeat sender started", n.id)
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for range ticker.C {
		if !n.isLeader() {
			continue
		}
		n.mu.RLock()
		term := n.currentTerm
		n.mu.RUnlock()

		for _, peer := range n.peers {
			go n.sendHeartbeat(peer, term)
		}
	}
}

func (n *Node) sendHeartbeat(peer Peer, term int32) {
	conn, client, err := dial(peer.Addr)
	if err != nil {
		log.Printf("[Node %d] cannot connect to Node %d: %v", n.id, peer.ID, err)
		return
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	ack, err := client.Heartbeat(ctx, &pb.HeartbeatMsg{
		LeaderId: n.id,
		Term:     term,
	})
	if err != nil {
		log.Printf("[Node %d] heartbeat to Node %d failed: %v", n.id, peer.ID, err)
		return
	}
	log.Printf("[Node %d] heartbeat ack from Node %d ok=%v", n.id, peer.ID, ack.Ok)
}

func (n *Node) runTimeoutDetector() {
	log.Printf("[Node %d] timeout detector started", n.id)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		if n.isLeader() {
			continue
		}
		n.mu.RLock()
		last := n.lastHeartbeat
		n.mu.RUnlock()

		if time.Since(last) > heartbeatTimeout {
			log.Printf("[Node %d] heartbeat timeout — triggering election", n.id)
			n.triggerElection()
		}
	}
}
