package broker

import (
	"net"
	"sync"

	"github.com/elliotchance/orderedmap/v3"
)

type Consumers struct {
	mu        sync.RWMutex
	next      *orderedmap.Element[*net.Conn, any]
	consumers *orderedmap.OrderedMap[*net.Conn, any]
}

func NewConsumers() *Consumers {
	return &Consumers{
		consumers: orderedmap.NewOrderedMap[*net.Conn, any](),
	}
}

func (c *Consumers) NextInRing() *net.Conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unsafeNextInRing()
	if c.next == nil {
		return nil
	}
	return c.next.Key
}

func (c *Consumers) unsafeNextInRing() {
	if c.next == nil || c.next.Next() == nil {
		c.next = c.consumers.Front()
	} else {
		c.next = c.next.Next()
	}
}

func (c *Consumers) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.consumers.Len()
}

func (c *Consumers) Add(conn *net.Conn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.consumers.Set(conn, struct{}{})
}

func (c *Consumers) Remove(conn *net.Conn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.next != nil && c.next.Key == conn {
		c.unsafeNextInRing()
	}
	return c.consumers.Delete(conn)
}
