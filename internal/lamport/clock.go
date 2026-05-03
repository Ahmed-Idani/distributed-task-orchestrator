package lamport

import "sync"

type Clock struct {
	mu  sync.Mutex
	val int64
}

func (c *Clock) Tick() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.val++
	return c.val
}

func (c *Clock) Update(received int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if received > c.val {
		c.val = received
	}
	c.val++
	return c.val
}

func (c *Clock) Value() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.val
}