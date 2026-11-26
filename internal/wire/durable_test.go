package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// TestDurableFlagRoundTrip verifies the u8 flags prefix on PUT/DELETE/BATCH
// survives encode→decode for both flag values, and that the default zero
// value means non-durable.
func TestDurableFlagRoundTrip(t *testing.T) {
	cases := []Request{
		&PutRequest{Durable: true, Key: []byte("k"), Value: []byte("v")},
		&PutRequest{Durable: false, Key: []byte("k2"), Value: nil},
		&DeleteRequest{Durable: true, Key: []byte("k")},
		&DeleteRequest{Durable: false, Key: []byte("k2")},
		&BatchRequest{Durable: true, Entries: []BatchEntry{
			{Key: []byte("a"), Value: []byte("1")},
			{Key: []byte("b"), Delete: true},
		}},
		&BatchRequest{Durable: false, Entries: []BatchEntry{
			{Key: []byte("a"), Value: []byte("1")},
		}},
	}
	for _, req := range cases {
		frame, err := EncodeRequest(req)
		if err != nil {
			t.Fatalf("EncodeRequest %#v: %v", req, err)
		}
		tag, body, err := ReadFrame(bytes.NewReader(frame))
		if err != nil {
			t.Fatalf("ReadFrame: %v", err)
		}
		got, err := DecodeRequest(Op(tag), body)
		if err != nil {
			t.Fatalf("DecodeRequest: %v", err)
		}
		if !requestsEqual(got, req) {
			t.Fatalf("round-trip mismatch:\nwant %#v\n got %#v", req, got)
		}
	}
}

// TestDurableFlagIsFirstBodyByte pins the exact wire layout: flags occupy
// the first byte of the body immediately after the opcode.
func TestDurableFlagIsFirstBodyByte(t *testing.T) {
	frame, err := EncodeRequest(&PutRequest{Durable: true, Key: []byte("k"), Value: []byte("v")})
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	// frame = u32 len | u8 opcode | u8 flags | ...
	if frame[5] != FlagDurable {
		t.Fatalf("flags byte: got 0x%02x want 0x%02x", frame[5], FlagDurable)
	}

	// A non-durable request must carry a zero flags byte.
	frame2, err := EncodeRequest(&PutRequest{Key: []byte("k"), Value: []byte("v")})
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	if frame2[5] != 0 {
		t.Fatalf("default flags byte: got 0x%02x want 0x00", frame2[5])
	}
}

// TestReservedFlagBitsRejected ensures an unknown flag bit (a newer client
// speaking to an older server) is a BAD_REQUEST-class ProtocolError rather
// than being silently ignored — silently dropping a durability request
// would defeat the feature.
func TestReservedFlagBitsRejected(t *testing.T) {
	// Hand-build a PUT body with an undefined flag bit 0x02 set.
	body := []byte{
		0x02,       // flags: undefined bit
		0, 0, 0, 1, // klen=1
		'k',
		0, 0, 0, 0, // vlen=0
	}
	if _, err := DecodeRequest(OpPut, body); !isProtocolErr(err) {
		t.Fatalf("PUT reserved flag: want ProtocolError, got %v", err)
	}

	// Same check for DELETE and BATCH.
	delBody := []byte{0x80, 0, 0, 0, 1, 'k'}
	if _, err := DecodeRequest(OpDelete, delBody); !isProtocolErr(err) {
		t.Fatalf("DELETE reserved flag: want ProtocolError, got %v", err)
	}

	batchBody := []byte{
		0x04,       // flags: undefined bit
		0, 0, 0, 1, // count=1
		BatchOpPut,
		0, 0, 0, 1, // klen=1
		'k',
		0, 0, 0, 0, // vlen=0
	}
	if _, err := DecodeRequest(OpBatch, batchBody); !isProtocolErr(err) {
		t.Fatalf("BATCH reserved flag: want ProtocolError, got %v", err)
	}
}

// TestDurableFlagAcceptedOnAllWriteOps confirms the only defined bit is
// accepted (no false rejection) across PUT/DELETE/BATCH.
func TestDurableFlagAcceptedOnAllWriteOps(t *testing.T) {
	putBody := []byte{FlagDurable, 0, 0, 0, 1, 'k', 0, 0, 0, 0}
	req, err := DecodeRequest(OpPut, putBody)
	if err != nil {
		t.Fatalf("durable PUT decode: %v", err)
	}
	if !req.(*PutRequest).Durable {
		t.Fatal("durable PUT: Durable flag not decoded")
	}

	delBody := []byte{FlagDurable, 0, 0, 0, 1, 'k'}
	req, err = DecodeRequest(OpDelete, delBody)
	if err != nil {
		t.Fatalf("durable DELETE decode: %v", err)
	}
	if !req.(*DeleteRequest).Durable {
		t.Fatal("durable DELETE: Durable flag not decoded")
	}

	batchBody := []byte{
		FlagDurable,
		0, 0, 0, 1, // count=1
		BatchOpPut,
		0, 0, 0, 1, 'k',
		0, 0, 0, 0,
	}
	req, err = DecodeRequest(OpBatch, batchBody)
	if err != nil {
		t.Fatalf("durable BATCH decode: %v", err)
	}
	if !req.(*BatchRequest).Durable {
		t.Fatal("durable BATCH: Durable flag not decoded")
	}
}

// TestDurabilityUncertainStatusString pins the new status code's numeric
// value (0x06) and name, so an accidental renumbering is caught.
func TestDurabilityUncertainStatusString(t *testing.T) {
	if StatusDurabilityUncertain != 0x06 {
		t.Fatalf("StatusDurabilityUncertain = 0x%02x, want 0x06", StatusDurabilityUncertain)
	}
	if StatusDurabilityUncertain.String() != "DURABILITY_UNCERTAIN" {
		t.Fatalf("String = %q", StatusDurabilityUncertain.String())
	}
	// Error envelopes with the new status must round-trip.
	var buf bytes.Buffer
	if err := WriteError(&buf, StatusDurabilityUncertain, "fsync failed"); err != nil {
		t.Fatalf("WriteError: %v", err)
	}
	tag, ebody, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if Status(tag) != StatusDurabilityUncertain {
		t.Fatalf("tag = 0x%02x", tag)
	}
	msg, err := DecodeError(ebody)
	if err != nil {
		t.Fatalf("DecodeError: %v", err)
	}
	if msg != "fsync failed" {
		t.Fatalf("msg = %q", msg)
	}
}

// TestLegacyPutBodyWithoutFlagsIsRejected documents the versioned
// boundary: a pre-flags PUT body (no flags byte) is malformed under the
// new schema and must surface as a ProtocolError, not be misparsed.
func TestLegacyPutBodyWithoutFlagsIsRejected(t *testing.T) {
	// Old layout: u32 klen | key | u32 vlen | val — no flags byte.
	legacy := append(mustPack(uint32(1)), 'k')
	legacy = append(legacy, mustPack(uint32(0))...)
	if _, err := DecodeRequest(OpPut, legacy); !isProtocolErr(err) {
		t.Fatalf("legacy flagless PUT: want ProtocolError, got %v", err)
	}
}

func isProtocolErr(err error) bool {
	var pe *ProtocolError
	return errors.As(err, &pe)
}

// keep binary import referenced even if future edits trim other uses.
var _ = binary.BigEndian
