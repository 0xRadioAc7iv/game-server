package main

import (
	"context"
	"flag"
	"fmt"
	"math"
	"net"
	"os"
	"time"
)

const ACK_TIMEOUT = 5 * time.Second
const SESSION_TIMEOUT = 30 * time.Second

const MIN_TICK_RATE = 30
const MAX_TICK_RATE = 128

func main() {
	tickRate := flag.Uint("tick", 64, "Server's Tick Rate")
	flag.Parse()

	if *tickRate < MIN_TICK_RATE || *tickRate > MAX_TICK_RATE {
		fmt.Printf("Tick rate should be between 30 and 128")
		return
	}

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

	fmt.Printf("UDP server listening on %s\n", conn.LocalAddr().String())

	packetCh := make(chan IncomingPacket, 4096)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go udpReader(conn, packetCh)

	// Authoritative Loop
	runServerLoop(ctx, conn, *tickRate, packetCh)
}

func udpReader(conn *net.UDPConn, packetCh chan<- IncomingPacket) {
	buffer := make([]byte, 1200)

	for {
		n, remoteAddr, err := conn.ReadFromUDP(buffer)
		if err != nil {
			continue
		}

		pktBytes := make([]byte, n)
		copy(pktBytes, buffer[:n])

		packet := ParsePacket(pktBytes, n)
		if packet == nil {
			continue
		}

		packetCh <- IncomingPacket{
			packet:     packet,
			remoteAddr: remoteAddr,
		}
	}
}

func runServerLoop(
	ctx context.Context,
	conn *net.UDPConn,
	tickRate uint,
	packetCh <-chan IncomingPacket,
) {
	pending := make(map[uint64]*PendingSession)
	sessions := make(map[uint64]*Session)
	addrToPending := make(map[string]uint64)
	state := make(map[uint64]*ClientState)
	inputBuffer := make(map[uint64]ClientInput)

	tickTicker := time.NewTicker(time.Second / time.Duration(tickRate))
	cleanupTicker := time.NewTicker(5 * time.Second)

	defer tickTicker.Stop()
	defer cleanupTicker.Stop()

	for {
		select {

		case incoming := <-packetCh:
			handleMessage(
				conn,
				incoming.remoteAddr,
				incoming.packet,
				pending,
				sessions,
				addrToPending,
				state,
				inputBuffer,
			)

		case <-tickTicker.C:
			runTick(sessions, state, inputBuffer, tickRate)

		case <-cleanupTicker.C:
			cleanupSessions(pending, sessions, addrToPending)

		case <-ctx.Done():
			return
		}
	}
}

func runTick(
	sessions map[uint64]*Session,
	state map[uint64]*ClientState,
	inputBuffer map[uint64]ClientInput,
	tickRate uint,
) {
	diffs := make(map[uint64]*ClientState)

	for connId, input := range inputBuffer {
		s, ok := sessions[connId]
		if !ok {
			continue
		}

		oldState := state[connId]
		if oldState == nil {
			continue
		}

		validated := validateInput(input, tickRate)

		updated := &ClientState{
			posX: oldState.posX + validated.dX,
			posY: oldState.posY + validated.dY,
		}

		if oldState.posX != updated.posX || oldState.posY != updated.posY {
			state[connId] = updated
			diffs[connId] = updated
		}

		s.lastSeen = time.Now()
	}

	clear(inputBuffer)

	if len(diffs) > 0 {
		broadcastDiffs(sessions, diffs)
	}
}

func cleanupSessions(
	pending map[uint64]*PendingSession,
	sessions map[uint64]*Session,
	addrToPending map[string]uint64,
) {
	now := time.Now()

	for id, p := range pending {
		if now.Sub(p.timestamp) > ACK_TIMEOUT {
			delete(addrToPending, p.addr.String())
			delete(pending, id)
		}
	}

	for id, s := range sessions {
		if now.Sub(s.lastSeen) > SESSION_TIMEOUT {
			delete(sessions, id)
			fmt.Println("Session timed out:", id)
		}
	}
}

func handleMessage(
	conn *net.UDPConn,
	remoteAddr *net.UDPAddr,
	packet *Packet,
	pending map[uint64]*PendingSession,
	sessions map[uint64]*Session,
	addrToPending map[string]uint64,
	state map[uint64]*ClientState,
	inputBuffer map[uint64]ClientInput,
) {
	switch packet.PkType {
	case PK_SYN:
		handleSYN(conn, remoteAddr, pending, addrToPending)
	case PK_ACK:
		handleACK(conn, remoteAddr, packet.ConnID, pending, sessions, addrToPending, state)
	case PK_INPUT:
		handleInput(packet, sessions, inputBuffer)
	case PK_PING:
		handlePing(conn, remoteAddr, packet.ConnID, sessions)
	case PK_DISCONNECT:
		handleConnectionClose(packet.ConnID, sessions)
	}
}

func handleSYN(
	conn *net.UDPConn,
	addr *net.UDPAddr,
	pending map[uint64]*PendingSession,
	addrToPending map[string]uint64,
) {
	addrStr := addr.String()

	if existingID, ok := addrToPending[addrStr]; ok {
		msg := BuildPacket(&Packet{ConnID: existingID, PkType: PK_SYNACK})
		writeToConn(conn, addr, msg)
		return
	}

	connId := NewSessionID()

	pending[connId] = &PendingSession{
		addr:      addr,
		timestamp: time.Now(),
	}
	addrToPending[addrStr] = connId

	msg := BuildPacket(&Packet{ConnID: connId, PkType: PK_SYNACK})
	writeToConn(conn, addr, msg)
}

func handleACK(
	conn *net.UDPConn,
	addr *net.UDPAddr,
	connId uint64,
	pending map[uint64]*PendingSession,
	sessions map[uint64]*Session,
	addrToPending map[string]uint64,
	state map[uint64]*ClientState,
) {
	p, ok := pending[connId]
	if !ok || addr.String() != p.addr.String() {
		return
	}

	if time.Since(p.timestamp) > ACK_TIMEOUT {
		delete(addrToPending, p.addr.String())
		delete(pending, connId)
		return
	}

	sessions[connId] = &Session{
		id:          connId,
		conn:        conn,
		addr:        addr,
		lastRecvSeq: 0,
		sendSeq:     0,
		lastSeen:    time.Now(),
	}

	state[connId] = &ClientState{}

	initial := make(map[uint64]*ClientState)
	initial[connId] = state[connId]
	broadcastDiffs(sessions, initial)

	delete(pending, connId)
	delete(addrToPending, addr.String())

	fmt.Println("New Connection:", connId)
}

func handleInput(
	pk *Packet,
	sessions map[uint64]*Session,
	inputBuffer map[uint64]ClientInput,
) {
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

func handlePing(
	conn *net.UDPConn,
	addr *net.UDPAddr,
	connId uint64,
	sessions map[uint64]*Session,
) {
	s, ok := sessions[connId]
	if !ok {
		return
	}

	s.lastSeen = time.Now()

	msg := BuildPacket(&Packet{
		ConnID: connId,
		PkType: PK_PING,
	})

	writeToConn(conn, addr, msg)
}

func handleConnectionClose(
	connId uint64,
	sessions map[uint64]*Session,
) {
	if _, ok := sessions[connId]; !ok {
		return
	}

	delete(sessions, connId)
	fmt.Println("Connection Closed:", connId)
}

func validateInput(input ClientInput, tickRate uint) ClientInput {
	// TODO - adjust this later
	maxSpeed := 500.0 // units per second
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

func writeToConn(conn *net.UDPConn, addr *net.UDPAddr, data []byte) {
	_, _ = conn.WriteToUDP(data, addr)
}
