# Authoritative Game Server

This is a minimal authoritative multiplayer game server written in Go.

- Uses a TCP-like 3-way handshake for initiating a connection
- Keeps track of connected clients as a single `Session`
- Simple Packet Sequencing, Parsing & Encoding Protocol
- ACK timeout and Session Cleanup for memory management
- Simple client input validation to prevent speed hacks
- Broadcasts only the changed state (diffs) to the connected clients
- Configurable tick rate (number of times server sends updates to the clients in a second)
- A basic Python Client (pygame) example that just tracks player's positions and updates it in real-time
