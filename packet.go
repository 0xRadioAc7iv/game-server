package main

import (
	"encoding/binary"
	"net"
)

type PacketType int8

type IncomingPacket struct {
	packet     *Packet
	remoteAddr *net.UDPAddr
}

type Packet struct {
	ConnID  uint64
	PkType  PacketType
	Seq     uint32
	Payload []byte
}

const (
	PK_SYN PacketType = iota
	PK_SYNACK
	PK_ACK
	PK_INPUT
	PK_STATE
	PK_PING
	PK_DISCONNECT
)

const PacketHeaderSize = 13

func BuildPacket(p *Packet) []byte {
	buf := make([]byte, PacketHeaderSize+len(p.Payload))

	binary.BigEndian.PutUint64(buf[0:8], p.ConnID)
	buf[8] = byte(p.PkType)
	binary.BigEndian.PutUint32(buf[9:13], p.Seq)

	copy(buf[13:], p.Payload)

	return buf
}

func ParsePacket(buf []byte, n int) *Packet {
	if n < PacketHeaderSize {
		return nil
	}

	connID := binary.BigEndian.Uint64(buf[0:8])
	pkType := PacketType(buf[8])
	seq := binary.BigEndian.Uint32(buf[9:13])
	payload := buf[13:n]

	return &Packet{ConnID: connID, PkType: pkType, Seq: seq, Payload: payload}
}
