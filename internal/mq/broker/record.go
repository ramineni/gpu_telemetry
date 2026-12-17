package broker

import (
	"encoding/binary"
	"errors"
)

// Message is one unit of data in the queue. The broker never looks inside
// Payload. ID identifies the message so collectors can discard repeats.
type Message struct {
	ID      string
	Payload []byte
}

// Delivery is a message handed to a collector under a lease.
type Delivery struct {
	Offset  uint64 // position in the log; pass it back to Ack
	Message Message
	Attempt uint32 // 1 for the first delivery, 2 for the first redelivery, ...
}

var errMalformed = errors.New("malformed record")

// encodeRecord returns the bytes stored in the log for m:
// the ID length as a varint, the ID, then the payload.
func encodeRecord(m Message) []byte {
	b := make([]byte, 0, binary.MaxVarintLen64+len(m.ID)+len(m.Payload))
	b = binary.AppendUvarint(b, uint64(len(m.ID)))
	b = append(b, m.ID...)
	return append(b, m.Payload...)
}

// decodeRecord is the reverse of encodeRecord. The payload aliases b.
func decodeRecord(b []byte) (Message, error) {
	n, k := binary.Uvarint(b)
	if k <= 0 || n > uint64(len(b)-k) {
		return Message{}, errMalformed
	}
	end := k + int(n)
	return Message{ID: string(b[k:end]), Payload: b[end:]}, nil
}
