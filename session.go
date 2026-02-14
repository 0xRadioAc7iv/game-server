package main

import (
	"crypto/rand"
	"encoding/binary"
	"net"
	"time"
)

type Session struct {
	id   uint64
	addr *net.UDPAddr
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
