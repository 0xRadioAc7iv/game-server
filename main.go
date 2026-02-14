package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

const ACK_TIMEOUT = 5 * time.Second

var stateMut sync.Mutex

// Clients in handshake phase
var pending = map[uint64]*PendingSession{}

// Connected clients
var sessions = map[uint64]*Session{}

// Reverse Index of Pending and Session Maps
var addrToPending = map[string]uint64{}

func main() {
	addr, err := net.ResolveUDPAddr("udp", "localhost:3000")
	if err != nil {
		fmt.Println("Error resolving UDP address:", err)
		os.Exit(1)
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		os.Exit(1)
	}
	defer conn.Close()

	timeoutCtx, cancel := context.WithCancel(context.Background())
	go handlePendingTimeoutCleanup(timeoutCtx)
	defer cancel()

	fmt.Printf("UDP server listening on %s\n", conn.LocalAddr().String())

	buffer := make([]byte, 1024)
	for {
		n, remoteAddr, err := conn.ReadFromUDP(buffer)
		if err != nil {
			fmt.Println("Error reading from UDP:", err)
			continue
		}

		message := string(buffer[:n])
		go handleMessage(conn, remoteAddr, message)
	}
}

func handlePendingTimeoutCleanup(ctx context.Context) {
	ticker := time.NewTicker(ACK_TIMEOUT)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			now := time.Now()

			stateMut.Lock()
			for id, p := range pending {
				if now.Sub(p.timestamp) > ACK_TIMEOUT {
					delete(pending, id)
					delete(addrToPending, p.addr.String())
				}
			}
			stateMut.Unlock()
		case <-ctx.Done():
			return
		}
	}
}

func handleMessage(conn *net.UDPConn, remoteAddr *net.UDPAddr, message string) {
	msgParts := strings.Split(message, "|")

	switch msgParts[0] {
	case "SYN":
		handleSYN(conn, remoteAddr)
	case "ACK":
		if len(msgParts) < 2 {
			return
		}
		handleACK(remoteAddr, msgParts[1])
	case "CONN_CLOSE":
		if len(msgParts) < 2 {
			return
		}
		handleConnectionClose(msgParts[1])
	default:
		return
	}
}

func handleSYN(conn *net.UDPConn, addr *net.UDPAddr) {
	addrStr := addr.String()

	stateMut.Lock()
	if existingID, ok := addrToPending[addrStr]; ok {
		stateMut.Unlock()

		msg := strings.Join([]string{"SYN_ACK", fmt.Sprint(existingID)}, "|")
		_ = writeToConn(conn, addr, msg)
		return
	}

	connId := NewSessionID()

	pending[connId] = &PendingSession{addr: addr, timestamp: time.Now()}
	addrToPending[addr.String()] = connId
	stateMut.Unlock()

	msg := strings.Join([]string{"SYN_ACK", fmt.Sprint(connId)}, "|")
	_ = writeToConn(conn, addr, msg)
}

func handleACK(addr *net.UDPAddr, msg string) {
	connId, err := StringToUint64(msg)
	if err != nil {
		return
	}

	stateMut.Lock()
	defer stateMut.Unlock()

	p, ok := pending[connId]
	if !ok || addr.String() != p.addr.String() {
		return
	}

	if time.Since(p.timestamp) > ACK_TIMEOUT {
		delete(addrToPending, p.addr.String())
		delete(pending, connId)
		return
	}

	sessions[connId] = &Session{id: connId, addr: addr}
	delete(pending, connId)
	delete(addrToPending, addr.String())
	fmt.Println("New Connection:", connId)
}

func handleConnectionClose(msg string) {
	connId, err := StringToUint64(msg)
	if err != nil {
		return
	}

	stateMut.Lock()
	defer stateMut.Unlock()

	if _, ok := sessions[connId]; !ok {
		return
	}
	delete(sessions, connId)

	fmt.Println("Connection Closed:", connId)
}

func writeToConn(conn *net.UDPConn, addr *net.UDPAddr, data string) error {
	_, err := conn.WriteToUDP([]byte(data), addr)
	return err
}
