package message

import "encoding/binary"

func BuildAckFrame(topic string, groupId string) []byte {
	header := make([]byte, 2+len(topic))
	binary.BigEndian.PutUint16(header[0:2], uint16(len(topic)))
	copy(header[2:], []byte(topic))
	return append(header, []byte(groupId)...)
}

func ParseAckFrame(payload []byte) (topic string, groupId string, ok bool) {
	if len(payload) < 2 {
		return "", "", false
	}
	topicLen := int(binary.BigEndian.Uint16(payload[0:2]))
	topicPartLen := 2 + topicLen
	if len(payload) < topicPartLen+1 {
		return "", "", false
	}
	topic = string(payload[2:topicPartLen])
	groupId = string(payload[topicPartLen:])
	return topic, groupId, true
}
