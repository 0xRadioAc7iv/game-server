# Authoritative Game Server

A small authoritative multiplayer game server written in Go. Clients send movement input over UDP; the server validates and applies input on a fixed tick, then broadcasts changed player positions.

## Features

- UDP connection handshake (`SYN` → `SYNACK` → `ACK`)
- Sequenced client input and authoritative position updates
- Movement validation capped at 500 world units per second
- State-diff broadcasts to connected clients
- Configurable server tick rate (30–128 Hz; default 64 Hz)
- Pending handshake cleanup after 5 seconds and idle session cleanup after 30 seconds
- Example Python/Pygame client

## Requirements

- Go 1.25.6 or newer
- Python 3 and Pygame to run the example client

## Run the server

From the repository root:

```sh
go run .
```

Set the tick rate with `-tick` (valid range: 30–128):

```sh
go run . -tick 60
```

The server listens on UDP port `3000` by default. Set `PORT` to change it:

```sh
PORT=4000 go run . -tick 60
```

On PowerShell:

```powershell
$env:PORT = "4000"
go run . -tick 60
```

You can also build with `go build -o bin/game_server .` and run the resulting binary. The Makefile provides `make build` and `make run` targets.

## Run the example client

Start the server first, then in another terminal install Pygame and launch the client:

```sh
python -m pip install pygame
python client/main.py
```

The example connects to `localhost:3000`. Use **WASD** to move and **Escape** or the window close button to exit. To connect from another machine, change `server_addr` in `client/main.py` to the server's reachable host and UDP port, and allow that UDP port through the host firewall.

## Docker

Build and run the container, publishing UDP port 3000:

```sh
docker build -t game-server .
docker run --rm -p 3000:3000/udp game-server
```

To select another port, set `PORT` and publish the matching UDP port:

```sh
docker run --rm -e PORT=4000 -p 4000:4000/udp game-server
```

## Wire protocol

Every datagram starts with a 13-byte header, with multi-byte integers in network (big-endian) byte order:

| Offset | Size | Field |
| --- | ---: | --- |
| 0 | 8 bytes | Connection ID (`uint64`) |
| 8 | 1 byte | Packet type |
| 9 | 4 bytes | Sequence number (`uint32`) |
| 13 | remaining | Payload |

Packet types are `SYN` (0), `SYNACK` (1), `ACK` (2), `INPUT` (3), `STATE` (4), `PING` (5), and `DISCONNECT` (6). Input payloads contain signed 64-bit `dx` and `dy` values. State payloads contain a 16-bit entry count followed by entries of `uint64` connection ID and signed 64-bit X and Y positions. The Python packet helpers in `client/packet.py` show the encoding and decoding details.

## Notes

This is an example project, not a production-ready networking stack. UDP does not guarantee delivery or ordering; sequence numbers reject stale input, but state updates are not retransmitted. The sample client does not currently send periodic pings, so an idle session can time out after 30 seconds.
