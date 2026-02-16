package main

import (
	"crypto/rand"
	"encoding/binary"
	"net"
	"time"
)

type Session struct {
	id          uint64
	conn        *net.UDPConn
	addr        *net.UDPAddr
	lastRecvSeq uint32
	sendSeq     uint32
	lastSeen    time.Time
}

type PendingSession struct {
	addr      *net.UDPAddr
	timestamp time.Time
}

func NewSessionID() uint64 {
	var id uint64
	_ = binary.Read(rand.Reader, binary.BigEndian, &id)
	return id
}
