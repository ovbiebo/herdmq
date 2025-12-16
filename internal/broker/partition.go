package broker

import (
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/ovbiebo/herdmq/internal/aol"
	"github.com/ovbiebo/herdmq/internal/broker/frame/message"
	"github.com/ovbiebo/herdmq/internal/broker/frame/operation"
	"github.com/ovbiebo/herdmq/internal/broker/frame/transport"
	"github.com/ovbiebo/herdmq/internal/queue"
)

type PartitionFactory interface {
	Create(key string, c *Consumers) (*Partition, error)
}

type DefaultPartitionFactory struct {
	CreateUnsafeByteSliceQueue func() *queue.UnsafeQueue[[]byte]
	AppendOnlyLogFactory       aol.Factory
}

func (pf *DefaultPartitionFactory) Create(key string, c *Consumers) (*Partition, error) {
	l, err := pf.AppendOnlyLogFactory.Create(key)
	if err != nil {
		return nil, err
	}

	p := &Partition{
		key:                        key,
		appendOnlyLog:              l,
		readyCh:                    make(chan any, 1),
		consumers:                  c,
		createUnsafeByteArrayQueue: pf.CreateUnsafeByteSliceQueue,
		readyQueue:                 queue.UnsafeQueue[*ReadyQueueEntry]{},
		unsafeQueueMap:             make(map[string]*queue.UnsafeQueue[[]byte]),
	}

	err = p.Init()
	if err != nil {
		return nil, err
	}
	return p, nil
}

type ReadyQueueEntry struct {
	groupId string
	payload []byte
}

type Partition struct {
	key                        string
	mu                         sync.RWMutex
	once                       sync.Once
	createUnsafeByteArrayQueue func() *queue.UnsafeQueue[[]byte]
	readyQueue                 queue.UnsafeQueue[*ReadyQueueEntry]
	unsafeQueueMap             map[string]*queue.UnsafeQueue[[]byte]
	appendOnlyLog              *aol.Log
	readyCh                    chan any
	consumers                  *Consumers
}

func (p *Partition) Init() (err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.once.Do(func() {
		// Iterate through all log records
		it := p.appendOnlyLog.Iter()
		for {
			log, e := it.Next()
			if e != nil {
				if !errors.Is(e, io.EOF) {
					err = e
				}
				break
			}

			op, payload, ok := operation.ParseFrame(log)
			if !ok {
				err = ErrInvalidMessage
				return
			}

			switch op {
			case operation.ENQUEUE:
				_, groupId, _, ok := message.ParseMsgFrame(payload)
				if !ok {
					err = ErrInvalidMessage
					return
				}
				p.enqueue(groupId, payload)
			case operation.SENT:
				groupId := string(payload)
				queue := p.unsafeQueueMap[groupId]
				queue.Unblock()
			case operation.ACK:
				groupId := string(payload)
				p.dequeueAndBlock(groupId)
			case operation.NACK:
				groupId := string(payload)
				queue := p.unsafeQueueMap[groupId]
				queue.Block()
			default:
				// unknown type
			}
		}

		for groupId, queue := range p.unsafeQueueMap {
			if queue.Len() > 0 && queue.IsBlocked() {
				p.readyQueue.Enqueue(&ReadyQueueEntry{
					groupId: groupId,
					payload: queue.Peek(),
				})
			}
		}

		go p.consumerLoop()
	})

	switch err {
	case io.EOF:
		return nil
	default:
		return err
	}
}

func (p *Partition) ready() {
	select {
	case p.readyCh <- struct{}{}:
	default:
	}
}

func (p *Partition) onConsumerAdded() {
	if p.peek() != nil {
		p.ready()
	}
}

func (p *Partition) onMessage(groupId string, msg []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	// log
	op := operation.BuildFrame(operation.ENQUEUE, msg)
	_, err := p.appendOnlyLog.Append(op)
	if err != nil {
		fmt.Println(err)
		return err
	}

	// enqueue
	p.enqueue(groupId, msg)
	queue := p.unsafeQueueMap[groupId]
	if queue.Len() == 1 {
		p.readyQueue.Enqueue(
			&ReadyQueueEntry{
				groupId: groupId,
				payload: msg,
			},
		)
	}
	if p.consumers.Len() > 0 {
		p.ready()
	}
	return nil
}

func (p *Partition) onAck(groupId string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	op := operation.BuildFrame(operation.ACK, []byte(groupId))
	queue, found := p.unsafeQueueMap[groupId]
	if !found || queue.Len() <= 0 {
		return errors.New("queue not found")
	} else {
		_, err := p.appendOnlyLog.Append(op)
		if err != nil {
			return err
		}
	}

	ok := p.dequeueAndBlock(groupId)
	if ok {
		queue := p.unsafeQueueMap[groupId]
		if queue.Len() > 0 {
			p.readyQueue.Enqueue(
				&ReadyQueueEntry{
					groupId: groupId,
					payload: queue.Peek(),
				},
			)
		}
	}
	if p.consumers.Len() > 0 {
		p.ready()
	}
	return nil
}

func (p *Partition) onNack(groupId string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	op := operation.BuildFrame(operation.NACK, []byte(groupId))
	queue, found := p.unsafeQueueMap[groupId]
	if !found || queue.Len() <= 0 {
		return errors.New("queue not found")
	} else {
		_, err := p.appendOnlyLog.Append(op)
		if err != nil {
			return err
		}
	}

	queue.Block()
	p.readyQueue.Enqueue(
		&ReadyQueueEntry{
			groupId: groupId,
			payload: queue.Peek(),
		},
	)
	if p.consumers.Len() > 0 {
		p.ready()
	}
	return nil
}

func (p *Partition) enqueue(groupId string, value []byte) {
	q, found := p.unsafeQueueMap[groupId]
	if !found {
		q = p.createUnsafeByteArrayQueue()
		q.Block()
		p.unsafeQueueMap[groupId] = q
	}

	q.Enqueue(value)
}

func (p *Partition) dequeueAndBlock(groupId string) bool {
	queue, found := p.unsafeQueueMap[groupId]
	if !found {
		return false
	}

	_, ok := queue.Dequeue()
	if ok {
		queue.Block()
	}
	return ok
}

func (p *Partition) peek() *ReadyQueueEntry {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.unsafePeek()
}

func (p *Partition) unsafePeek() *ReadyQueueEntry {
	return p.readyQueue.Peek()
}

func (p *Partition) next() *ReadyQueueEntry {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.readyQueue.Dequeue()
	return p.unsafePeek()
}

func (p *Partition) consumerLoop() {
	for {
		<-p.readyCh

		for entry := p.peek(); entry != nil; entry = p.next() {
			for conn := p.consumers.NextInRing(); conn != nil; conn = p.consumers.NextInRing() {
				err := transport.WriteFrame(*conn, transport.MSG_MESSAGE, entry.payload)
				if err == nil {
					op := operation.BuildFrame(operation.SENT, []byte(entry.groupId))
					p.mu.Lock()
					p.appendOnlyLog.Append(op)
					queue, found := p.unsafeQueueMap[entry.groupId]
					if found {
						queue.Unblock()
					}
					p.mu.Unlock()
					break
				}
			}

			if p.consumers.Len() == 0 {
				break
			}
		}
	}
}
