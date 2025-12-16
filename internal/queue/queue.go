package queue

// Node represents a Node in the queue
type Node[T any] struct {
	value T
	next  *Node[T]
}

// UnsafeQueue represents a FIFO Queue. It is not thread-safe.
type UnsafeQueue[T any] struct {
	head    *Node[T]
	tail    *Node[T]
	length  int
	blocked bool
}

func NewUnsafeQueue[T any]() *UnsafeQueue[T] {
	return &UnsafeQueue[T]{}
}

// Enqueue adds a value to the back of the queue
func (q *UnsafeQueue[T]) Enqueue(value T) {
	node := &Node[T]{value: value}

	if q.tail != nil {
		q.tail.next = node
	} else {
		// Empty queue, head also points to the new node
		q.head = node
	}
	q.tail = node
	q.length++
}

// Dequeue removes and returns a value from the front of the queue
func (q *UnsafeQueue[T]) Dequeue() (T, bool) {
	var zero T
	if q.blocked || q.head == nil {
		return zero, false
	}

	node := q.head
	q.head = node.next
	if q.head == nil {
		q.tail = nil // Queue is now empty
	}

	value := node.value

	q.length--
	return value, true
}

// Peek returns the value at the front without removing it
func (q *UnsafeQueue[T]) Peek() T {
	var zero T
	if q.head == nil {
		return zero
	}
	return q.head.value
}

// Len returns the current length of the queue
func (q *UnsafeQueue[T]) Len() int {
	return q.length
}

func (q *UnsafeQueue[T]) IsBlocked() bool {
	return q.blocked
}

func (q *UnsafeQueue[T]) Block() {
	q.blocked = true
}

func (q *UnsafeQueue[T]) Unblock() {
	q.blocked = false
}
