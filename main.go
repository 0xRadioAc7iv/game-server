package main

import (
	"context"
	"flag"
	"fmt"
	"math"
	"net"
	"os"
	"sync"
	"time"
)

const ACK_TIMEOUT = 5 * time.Second
const SESSION_TIMEOUT = 15 * time.Second

const MIN_TICK_RATE = 30
const MAX_TICK_RATE = 128

var stateMut sync.Mutex

// Clients in handshake phase
var pending map[uint64]*PendingSession

// Connected clients
var sessions map[uint64]*Session

// Reverse Index of pending
var addrToPending map[string]uint64

// Server "Authoritative" state of all the connected clients
var state map[uint64]*ClientState

// This is the place where the inputs are aggregated
// before they are validated and added to the server state
var inputBuffer map[uint64]ClientInput

func main() {
	tickRate := *flag.Uint("tick", 64, "Server's Tick Rate")

	if tickRate < MIN_TICK_RATE || tickRate > MAX_TICK_RATE {
		fmt.Printf("Tick rate should be between 30 and 128")
		return
	}

	pending = make(map[uint64]*PendingSession)
	sessions = make(map[uint64]*Session)
	addrToPending = make(map[string]uint64)
	state = make(map[uint64]*ClientState)
	inputBuffer = make(map[uint64]ClientInput)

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

	tickCtx, tickCancel := context.WithCancel(context.Background())
	go handleServerTick(tickCtx, tickRate)
	defer tickCancel()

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

func handleServerTick(ctx context.Context, tickRate uint) {
	ticker := time.NewTicker(time.Second / time.Duration(tickRate))
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			stateMut.Lock()

			localInputs := make(map[uint64]ClientInput, len(inputBuffer))
			for id, in := range inputBuffer {
				localInputs[id] = in
			}
			clear(inputBuffer)

			localSessions := make(map[uint64]*Session, len(sessions))
			for id, s := range sessions {
				localSessions[id] = s
			}

			stateMut.Unlock()

			diffs := make(map[uint64]*ClientState)

			for connId, input := range localInputs {
				_, ok := localSessions[connId]
				if !ok {
					continue
				}

				oldState := state[connId]
				if oldState == nil {
					continue
				}

				validated := validateInput(oldState, input, tickRate)
				updated := &ClientState{
					posX: oldState.posX + validated.dX,
					posY: oldState.posY + validated.dY,
				}

				if oldState.posX != updated.posX || oldState.posY != updated.posY {
					state[connId] = updated
					diffs[connId] = updated
				}
			}

			if len(diffs) > 0 {
				broadcastDiffs(localSessions, diffs)
			}
		case <-ctx.Done():
			return
		}
	}
}

func validateInput(current *ClientState, input ClientInput, tickRate uint) ClientInput {
	// TODO - adjust this later
	maxSpeed := 5.0 // units per second
	dt := 1.0 / float64(tickRate)
	maxMove := maxSpeed * dt

	mag := math.Sqrt(float64(input.dX*input.dX + input.dY*input.dY))
	if mag > maxMove {
		scale := maxMove / mag
		input.dX = int64(float64(input.dX) * scale)
		input.dY = int64(float64(input.dY) * scale)
	}

	return input
}

func broadcastDiffs(sessions map[uint64]*Session, diffs map[uint64]*ClientState) {
	for _, s := range sessions {
		payload := EncodeStateDiff(diffs)

		packet := BuildPacket(&Packet{
			ConnID:  s.id,
			PkType:  PK_STATE,
			Seq:     s.sendSeq + 1,
			Payload: payload,
		})

		s.sendSeq++

		writeToConn(s.conn, s.addr, packet)
	}
}

func handleMessage(conn *net.UDPConn, remoteAddr *net.UDPAddr, packet *Packet) {
	switch packet.PkType {
	case PK_SYN:
		handleSYN(conn, remoteAddr)
	case PK_ACK:
		handleACK(conn, remoteAddr, packet.ConnID)
	case PK_INPUT:
		handleInput(packet)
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

func handleACK(conn *net.UDPConn, addr *net.UDPAddr, connId uint64) {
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

	sessions[connId] = &Session{id: connId, conn: conn, addr: addr, lastRecvSeq: 0, sendSeq: 0}
	delete(pending, connId)
	delete(addrToPending, addr.String())
	fmt.Println("New Connection:", connId)
}

func handleInput(pk *Packet) {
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

	clientInput := ParseClientInput(pk.Payload)
	inputBuffer[pk.ConnID] = *clientInput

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
