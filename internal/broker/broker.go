package broker

import (
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/ovbiebo/herdmq/internal/broker/frame/message"
	"github.com/ovbiebo/herdmq/internal/broker/frame/transport"
	"github.com/ovbiebo/herdmq/internal/config"
)

type Broker struct {
	Addr         string
	TopicFactory TopicFactory
	mu           sync.RWMutex
	topicMap     map[string]*topic
}

func NewBroker(addr string, tf TopicFactory) *Broker {
	return &Broker{
		Addr:         addr,
		TopicFactory: tf,
		topicMap:     make(map[string]*topic),
	}
}

func (b *Broker) Start(topicCfgs []config.TopicConfig) error {
	for _, cfg := range topicCfgs {
		topic, err := b.TopicFactory.Create(cfg)
		if err != nil {
			return err
		}
		b.mu.Lock()
		b.topicMap[cfg.Name] = topic
		b.mu.Unlock()
	}

	ln, err := net.Listen("tcp", b.Addr)
	if err != nil {
		return err
	}
	fmt.Println("TCP server listening on", b.Addr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			continue
		}
		fmt.Printf("connect: %s\n", conn.RemoteAddr())
		go b.handleClient(conn)
	}
}

func (b *Broker) resolveTopic(name string) (*topic, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	topic, found := b.topicMap[string(name)]
	return topic, found
}

func (b *Broker) handleClient(conn net.Conn) {
	defer func() {
		b.mu.RLock()
		for _, topic := range b.topicMap {
			topic.removeSubscription(&conn)
		}
		b.mu.RUnlock()
		conn.Close()
	}()

	for {
		intent, payload, err := transport.ReadFrame(conn)
		if err != nil {
			if err != io.EOF {
				fmt.Println("readFrame error:", err)
			}
			return
		}

		switch intent {
		case transport.MSG_SUBSCRIBE:
			topicName := payload
			topic, found := b.resolveTopic(string(topicName))
			if !found {
				continue
			}
			topic.addSubscription(&conn)
			// optionally send a confirmation
		case transport.MSG_UNSUBSCRIBE:
			topicName := payload
			topic, found := b.resolveTopic(string(topicName))
			if !found {
				continue
			}
			topic.removeSubscription(&conn)
		case transport.MSG_PUBLISH:
			topicName, groupId, _, ok := message.ParseMsgFrame(payload)
			if !ok {
				fmt.Println(ErrInvalidMessage.Error())
				continue
			}
			topic, found := b.resolveTopic(string(topicName))
			if !found {
				continue
			}
			topic.onMessage(groupId, payload)
		case transport.MSG_ACK:
			topicName, groupId, ok := message.ParseAckFrame(payload)
			if !ok {
				fmt.Println(ErrInvalidMessage.Error())
				continue
			}
			topic, found := b.resolveTopic(string(topicName))
			if !found {
				continue
			}
			topic.onAck(groupId)
		case transport.MSG_NACK:
			topicName, groupId, ok := message.ParseAckFrame(payload)
			if !ok {
				fmt.Println(ErrInvalidMessage.Error())
				continue
			}
			topic, found := b.resolveTopic(string(topicName))
			if !found {
				continue
			}
			topic.onNack(groupId)
		default:
			// unknown type
		}
	}
}
