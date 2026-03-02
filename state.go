package main

import "encoding/binary"

type ClientState struct {
	posX int32
	posY int32
}

type ClientInput struct {
	dX int32
	dY int32
}

func ParseClientState(stateBytes []byte) *ClientState {
	posX := binary.BigEndian.Uint64(stateBytes[0:8])
	posY := binary.BigEndian.Uint64(stateBytes[8:16])

	return &ClientState{
		posX: int32(posX),
		posY: int32(posY),
	}
}

func ParseClientInput(stateBytes []byte) *ClientInput {
	dX := binary.BigEndian.Uint64(stateBytes[0:8])
	dY := binary.BigEndian.Uint64(stateBytes[8:16])

	return &ClientInput{
		dX: int32(dX),
		dY: int32(dY),
	}
}

func EncodeStateDiff(diffs map[uint64]*ClientState) []byte {
	count := uint16(len(diffs))

	// 2 bytes for count
	size := 2 + int(count)*24
	buf := make([]byte, size)

	// write count
	binary.BigEndian.PutUint16(buf[0:2], count)

	offset := 2

	for connId, st := range diffs {
		binary.BigEndian.PutUint64(buf[offset:offset+8], connId)
		offset += 8

		binary.BigEndian.PutUint64(buf[offset:offset+8], uint64(st.posX))
		offset += 8

		binary.BigEndian.PutUint64(buf[offset:offset+8], uint64(st.posY))
		offset += 8
	}

	return buf
}
