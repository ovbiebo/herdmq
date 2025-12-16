package transport

import (
	"encoding/binary"
	"io"
	"net"
)

// First part of frame, specifying the intent of the message i.e. [intent][lengthPrefix][payload]
type Intent byte

type Payload []byte

const (
	MSG_SUBSCRIBE   Intent = 0x01
	MSG_UNSUBSCRIBE Intent = 0x02
	MSG_PUBLISH     Intent = 0x03
	MSG_MESSAGE     Intent = 0x04 // server -> client
	MSG_ACK         Intent = 0x05
	MSG_NACK        Intent = 0x06
)

func ReadFrame(conn net.Conn) (Intent, Payload, error) {
	// Streams the first 5 bytes and takes it as the incoming message header
	headerBuffer := make([]byte, 5)
	_, err := io.ReadFull(conn, headerBuffer)
	if err != nil {
		return 0x00, nil, err
	}

	intent := Intent(headerBuffer[0])
	lengthPrefix := headerBuffer[1:]

	// Creates a buffer of the size gotten above and streams the next series of bytes into it
	size := binary.BigEndian.Uint32(lengthPrefix)
	msgBuffer := make([]byte, size)
	_, err = io.ReadFull(conn, msgBuffer)
	return intent, msgBuffer, err
}

func WriteFrame(conn net.Conn, intent Intent, payload Payload) error {
	// Computes the intent and length prefix for the message and sends a length-prefixed frame containing the message
	header := make([]byte, 5)
	header[0] = byte(intent)
	binary.BigEndian.PutUint32(header[1:5], uint32(len(payload)))
	_, err := conn.Write(append(header, payload...))
	return err
}
