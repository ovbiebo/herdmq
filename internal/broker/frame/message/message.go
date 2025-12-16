package message

import "encoding/binary"

type Message []byte

func BuildMsgFrame(topic string, groupId string, msg Message) []byte {
	topicPartLen := 2 + len(topic)
	groupIdPartLen := 2 + len(groupId)
	header := make([]byte, topicPartLen+groupIdPartLen)
	binary.BigEndian.PutUint16(header[0:2], uint16(len(topic)))
	copy(header[2:], []byte(topic))
	binary.BigEndian.PutUint16(header[topicPartLen:topicPartLen+2], uint16(len(groupId)))
	copy(header[topicPartLen+2:], []byte(groupId))
	return append(header, []byte(msg)...)
}

func ParseMsgFrame(payload []byte) (topic string, groupId string, msg Message, ok bool) {
	if len(payload) < 2 {
		return "", "", nil, false
	}
	topicLen := int(binary.BigEndian.Uint16(payload[0:2]))
	topicPartLen := 2 + topicLen
	if len(payload) < topicPartLen {
		return "", "", nil, false
	}
	topic = string(payload[2:topicPartLen])
	groupIdLen := int(binary.BigEndian.Uint16(payload[topicPartLen : topicPartLen+2]))
	groupIdPartLen := 2 + groupIdLen
	if len(payload) < topicPartLen+groupIdPartLen {
		return "", "", nil, false
	}
	groupId = string(payload[topicPartLen+2 : topicPartLen+groupIdPartLen])
	msg = payload[topicPartLen+groupIdPartLen:]
	return topic, groupId, msg, true
}
