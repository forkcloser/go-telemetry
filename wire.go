package telemetry

import (
	"encoding/binary"
	"math"
	"strings"
)

// The protobuf wire types OTLP's messages use
// (https://protobuf.dev/programming-guides/encoding/).
const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
	wireFixed32 = 5

	// lastField is the greatest number a field has.
	lastField = 1<<29 - 1
)

// message is a protobuf message being written. OTLP's messages are few and
// fixed, so each is written field by field, with no reflection and no
// generated code.
type message []byte

func (m *message) varint(value uint64) {
	*m = binary.AppendUvarint(*m, value)
}

func (m *message) tag(field, wire int) {
	m.varint(uint64(field)<<3 | uint64(wire)) // #nosec G115 -- a field number, a small constant
}

// uint writes a varint field, and nothing for zero, which is the field's
// default.
func (m *message) uint(field int, value uint64) {
	if value == 0 {
		return
	}

	m.tag(field, wireVarint)
	m.varint(value)
}

// fixed writes a fixed64 field, zero included: where a zero is the default
// and can be left out, the caller leaves it out.
func (m *message) fixed(field int, value uint64) {
	m.tag(field, wireFixed64)
	*m = binary.LittleEndian.AppendUint64(*m, value)
}

func (m *message) double(field int, value float64) {
	m.fixed(field, math.Float64bits(value))
}

// replacement stands for each run of bytes that is no UTF-8 in a string: a
// protobuf string is UTF-8, and a decoder refuses the whole message of one
// that is not.
const replacement = "\uFFFD"

// text writes a string field, and nothing for the empty string, which is
// the field's default.
func (m *message) text(field int, value string) {
	if value == "" {
		return
	}

	value = strings.ToValidUTF8(value, replacement)

	m.tag(field, wireBytes)
	m.varint(uint64(len(value)))
	*m = append(*m, value...)
}

// nested writes a field that holds a message already written, empty or not.
func (m *message) nested(field int, body []byte) {
	m.tag(field, wireBytes)
	m.varint(uint64(len(body)))
	*m = append(*m, body...)
}

// field is one field of a message being read: its number, how it is written,
// and what it holds, the value of a varint or the bytes of a text or of a
// message.
type field struct {
	number uint64
	wire   int
	value  uint64
	held   []byte
}

// read goes through the fields of a message another wrote, in order, and
// calls each with every field that is a varint or holds bytes. It reports
// whether the message is well formed to its end; of one that is not, each
// has been called with what came before the fault. A group, which is how a
// field was written before proto3 and is in none of OTLP's messages, is a
// fault here.
func read(written []byte, each func(field)) bool {
	const fixed32, fixed64 = 4, 8

	for len(written) > 0 {
		key, size := binary.Uvarint(written)
		if number := key >> 3; size <= 0 || number == 0 || number > lastField {
			return false
		}

		written = written[size:]
		found := field{number: key >> 3, wire: int(key & 7)} // #nosec G115 -- three bits

		// size is what the field's value takes of written, and zero or less
		// when there is no such value at its start.
		switch found.wire {
		case wireVarint:
			found.value, size = binary.Uvarint(written)
		case wireBytes:
			found.held, size = delimited(written)
		case wireFixed64:
			size = fixed64
		case wireFixed32:
			size = fixed32
		default:
			size = 0
		}

		if size <= 0 || size > len(written) {
			return false
		}

		written = written[size:]

		if found.wire == wireVarint || found.wire == wireBytes {
			each(found)
		}
	}

	return true
}

// delimited is the bytes at the start of written that their length comes
// before, and what the two take of written: nothing when written is cut
// short of them.
func delimited(written []byte) (held []byte, size int) {
	length, size := binary.Uvarint(written)
	if size <= 0 || length > uint64(len(written)-size) { // #nosec G115 -- what is left of written, never below zero
		return nil, 0
	}

	end := size + int(length) // #nosec G115 -- no more than written holds

	return written[size:end], end
}
