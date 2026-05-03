package main

import (
	"context"
	"log"
	"time"

	pb "distributed-task-orchestrator/internal/pb"
)

func (n *Node) triggerElection() {
	n.mu.Lock()
	n.currentTerm++
	newTerm := n.currentTerm
	n.currentLeader = n.id
	n.lastHeartbeat = time.Now()
	n.mu.Unlock()

	log.Printf("[Node %d] starting election for term %d", n.id, newTerm)

	for _, peer := range n.peers {
		if peer.ID >= n.id {
			continue
		}
		if n.isPeerAlive(peer) {
			log.Printf("[Node %d] Node %d is alive and has smaller ID — aborting election",
				n.id, peer.ID)
			n.mu.Lock()
			n.currentLeader = -1
			n.mu.Unlock()
			return
		}
	}

	log.Printf("[Node %d] elected as leader for term %d", n.id, newTerm)
	n.announceLeadership(newTerm)
}

func (n *Node) isPeerAlive(peer Peer) bool {
	conn, client, err := dial(peer.Addr)
	if err != nil {
		return false
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	_, err = client.Heartbeat(ctx, &pb.HeartbeatMsg{LeaderId: n.id, Term: 0})
	return err == nil
}

func (n *Node) announceLeadership(term int32) {
	ts := n.clock.Tick()
	msg := &pb.LeaderMsg{
		NewLeaderId: n.id,
		Term:        term,
		LamportTs:   ts,
	}

	for _, peer := range n.peers {
		go func(p Peer) {
			conn, client, err := dial(p.Addr)
			if err != nil {
				log.Printf("[Node %d] cannot announce to Node %d: %v", n.id, p.ID, err)
				return
			}
			defer conn.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()

			ack, err := client.AnnounceLeader(ctx, msg)
			if err != nil || !ack.Ok {
				log.Printf("[Node %d] Node %d rejected announcement: err=%v", n.id, p.ID, err)
				return
			}
			log.Printf("[Node %d] Node %d accepted leadership (term %d)", n.id, p.ID, term)
		}(peer)
	}
}
