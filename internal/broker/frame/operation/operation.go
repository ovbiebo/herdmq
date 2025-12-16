package operation

type Operation byte

const (
	ENQUEUE Operation = 0x01
	SENT    Operation = 0x02
	ACK     Operation = 0x03
	NACK    Operation = 0x04
)

func BuildFrame(op Operation, msg []byte) []byte {
	payload := []byte{byte(op)}
	return append(payload, []byte(msg)...)
}

func ParseFrame(payload []byte) (op Operation, msg []byte, ok bool) {
	if len(payload) < 1 {
		return 0x00, nil, false
	}
	op = Operation(payload[0])
	msg = payload[1:]
	return op, msg, true
}
