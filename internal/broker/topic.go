package broker

import (
	"errors"
	"fmt"
	"net"
	"strconv"

	xxhash "github.com/cespare/xxhash/v2"
	"github.com/ovbiebo/herdmq/internal/config"
)

var ErrInvalidMessage = errors.New("Invalid message")

type TopicFactory interface {
	Create(cfg config.TopicConfig) (*topic, error)
}

type DefaultTopicFactory struct {
	Dir              string
	PartitionFactory PartitionFactory
	CreateConsumers  func() *Consumers
}

func (tf *DefaultTopicFactory) Create(cfg config.TopicConfig) (*topic, error) {
	c := tf.CreateConsumers()

	numPartitions := 1
	if cfg.Concurrency > 1 {
		numPartitions = cfg.Concurrency
	}
	partitions := make([]*Partition, numPartitions)
	for i := range numPartitions {
		key := fmt.Sprintf("%v/topics/%v/%v", tf.Dir, cfg.Name, strconv.Itoa(i))
		p, err := tf.PartitionFactory.Create(key, c)
		if err != nil {
			return nil, err
		}
		partitions[i] = p
	}

	return &topic{
		name:             cfg.Name,
		PartitionFactory: tf.PartitionFactory,
		partitions:       partitions,
		readyCh:          make(chan any, 1),
		consumers:        c,
	}, nil
}

type topic struct {
	name             string
	config           config.TopicConfig
	PartitionFactory PartitionFactory
	partitions       []*Partition
	readyCh          chan any
	consumers        *Consumers
}

func (t *topic) addSubscription(conn *net.Conn) {
	t.consumers.Add(conn)
	for _, p := range t.partitions {
		p.onConsumerAdded()
	}
	fmt.Printf("subscribe: %s\n", (*conn).RemoteAddr())
}

func (t *topic) removeSubscription(conn *net.Conn) {
	happened := t.consumers.Remove(conn)
	if happened {
		fmt.Printf("unsubscribe: %s\n", (*conn).RemoteAddr())
	}
}

func (t *topic) onMessage(groupId string, payload []byte) error {
	return t.resolvePartition(groupId).onMessage(groupId, payload)
}

func (t *topic) onAck(groupId string) error {
	return t.resolvePartition(groupId).onAck(groupId)
}

func (t *topic) onNack(groupId string) error {
	return t.resolvePartition(groupId).onNack(groupId)
}

func (t *topic) resolvePartition(groupId string) *Partition {
	hash := xxhash.Sum64String(groupId)
	index := int(hash % uint64(len(t.partitions)))
	return t.partitions[index]
}

func (t *topic) partitionKey(key string, numPartitions int) int {
	hash := xxhash.Sum64String(key)
	return int(hash % uint64(numPartitions))
}
