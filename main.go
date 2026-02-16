package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"time"
)

const ACK_TIMEOUT = 5 * time.Second
const SESSION_TIMEOUT = 15 * time.Second

var stateMut sync.Mutex

// Clients in handshake phase
var pending = map[uint64]*PendingSession{}

// Connected clients
var sessions = map[uint64]*Session{}

// Reverse Index of pending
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

	sessionCleanupCtx, sessionCleanupCancel := context.WithCancel(context.Background())
	go handleSessionCleanup(sessionCleanupCtx)
	defer sessionCleanupCancel()

	fmt.Printf("UDP server listening on %s\n", conn.LocalAddr().String())

	buffer := make([]byte, 1200)
	for {
		n, remoteAddr, err := conn.ReadFromUDP(buffer)
		if err != nil {
			fmt.Println("Error reading from UDP:", err)
			continue
		}

		pktBytes := make([]byte, n)
		copy(pktBytes, buffer[:n])

		packet := ParsePacket(pktBytes, n)
		if packet == nil {
			return
		}

		go handleMessage(conn, remoteAddr, packet)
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

func handleSessionCleanup(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			now := time.Now()

			stateMut.Lock()
			for id, s := range sessions {
				if now.Sub(s.lastSeen) > SESSION_TIMEOUT {
					delete(sessions, id)
					fmt.Println("Session timed out:", id)
				}
			}
			stateMut.Unlock()

		case <-ctx.Done():
			return
		}
	}
}

func handleMessage(conn *net.UDPConn, remoteAddr *net.UDPAddr, packet *Packet) {
	switch packet.PkType {
	case PK_SYN:
		handleSYN(conn, remoteAddr)
	case PK_ACK:
		handleACK(remoteAddr, packet.ConnID)
	case PK_INPUT:
		handleInput(remoteAddr, packet)
	case PK_PING:
		handlePing(conn, remoteAddr, packet.ConnID)
	case PK_DISCONNECT:
		handleConnectionClose(packet.ConnID)
	default:
		return
	}
}

func handleSYN(conn *net.UDPConn, addr *net.UDPAddr) {
	addrStr := addr.String()

	stateMut.Lock()
	if existingID, ok := addrToPending[addrStr]; ok {
		stateMut.Unlock()

		msg := BuildPacket(&Packet{ConnID: existingID, PkType: PK_SYNACK, Seq: 0, Payload: nil})
		writeToConn(conn, addr, msg)
		return
	}

	connId := NewSessionID()

	pending[connId] = &PendingSession{addr: addr, timestamp: time.Now()}
	addrToPending[addr.String()] = connId
	stateMut.Unlock()

	msg := BuildPacket(&Packet{ConnID: connId, PkType: PK_SYNACK, Seq: 0, Payload: nil})
	writeToConn(conn, addr, msg)
}

func handleACK(addr *net.UDPAddr, connId uint64) {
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

	sessions[connId] = &Session{id: connId, addr: addr, lastRecvSeq: 0, sendSeq: 0}
	delete(pending, connId)
	delete(addrToPending, addr.String())
	fmt.Println("New Connection:", connId)
}

func handleInput(addr *net.UDPAddr, pk *Packet) {
	stateMut.Lock()
	defer stateMut.Unlock()

	s, ok := sessions[pk.ConnID]
	if !ok {
		return
	}

	if pk.Seq <= s.lastRecvSeq {
		return
	}

	s.lastSeen = time.Now()

	// TODO - Handle Input and Update State here (add to the Input Buffer)

	s.lastRecvSeq = pk.Seq
}

func handlePing(conn *net.UDPConn, addr *net.UDPAddr, connId uint64) {
	stateMut.Lock()
	defer stateMut.Unlock()

	s, ok := sessions[connId]
	if !ok {
		return
	}

	s.lastSeen = time.Now()
	msg := BuildPacket(&Packet{ConnID: connId, PkType: PK_PING, Seq: 0, Payload: nil})
	writeToConn(conn, addr, msg)
}

func handleConnectionClose(connId uint64) {
	stateMut.Lock()
	defer stateMut.Unlock()

	if _, ok := sessions[connId]; !ok {
		return
	}
	delete(sessions, connId)

	fmt.Println("Connection Closed:", connId)
}

func writeToConn(conn *net.UDPConn, addr *net.UDPAddr, data []byte) {
	_, _ = conn.WriteToUDP(data, addr)
}
