package main

import (
	"fmt"
	"net"
	"os"
)

var clients = NewSet[string]()
var waitingForSynAck = NewSet[string]()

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

	fmt.Printf("UDP server listening on %s\n", conn.LocalAddr().String())

	// Buffer to hold incoming data
	buffer := make([]byte, 1024)

	for {
		// Read data from a UDP connection
		n, remoteAddr, err := conn.ReadFromUDP(buffer)
		if err != nil {
			fmt.Println("Error reading from UDP:", err)
			continue
		}

		clientAddr := remoteAddr.String()
		message := string(buffer[:n])

		if clients.Contains(clientAddr) {
			go handleClientMessage(conn, remoteAddr, message)
			continue
		}

		go handleNewConnection(conn, remoteAddr, message)
	}
}

func handleNewConnection(conn *net.UDPConn, remoteAddr *net.UDPAddr, message string) {
	clientAddr := remoteAddr.String()

	if message == "SYN" {
		if waitingForSynAck.Contains(clientAddr) {
			return
		}
		err := writeToConn(conn, remoteAddr, "ACK")
		if err != nil {
			fmt.Println("Error sending ACK to client", err)
			return
		}
		waitingForSynAck.Add(clientAddr)
	}

	if message == "SYN_ACK" {
		if !waitingForSynAck.Contains(clientAddr) {
			return
		}
		clients.Add(clientAddr)
		waitingForSynAck.Delete(clientAddr)
		fmt.Println("New Connection:", remoteAddr.String())
	}

}

func handleClientMessage(conn *net.UDPConn, remoteAddr *net.UDPAddr, message string) {
	if message == "CONN_CLOSE" {
		clients.Delete(remoteAddr.String())
		fmt.Println("Connection Closed:", remoteAddr.String())
		return
	}
}

func writeToConn(conn *net.UDPConn, addr *net.UDPAddr, data string) error {
	_, err := conn.WriteToUDP([]byte(data), addr)
	if err != nil {
		return err
	}
	return nil
}
