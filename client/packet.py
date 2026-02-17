import struct

PK_SYN = 0
PK_SYNACK = 1
PK_ACK = 2
PK_INPUT = 3
PK_STATE = 4
PK_PING = 5
PK_DISCONNECT = 6

HEADER_SIZE = 13

def build_packet(conn_id, pk_type, seq, payload=b""):
    return (
        struct.pack(">Q", conn_id) +     # uint64 big endian
        struct.pack(">B", pk_type) +     # uint8
        struct.pack(">I", seq) +         # uint32 big endian
        payload
    )

def parse_packet(data):
    if len(data) < HEADER_SIZE:
        return None

    conn_id = struct.unpack(">Q", data[0:8])[0]
    pk_type = struct.unpack(">B", data[8:9])[0]
    seq = struct.unpack(">I", data[9:13])[0]
    payload = data[13:]

    return {
        "conn_id": conn_id,
        "pk_type": pk_type,
        "seq": seq,
        "payload": payload,
    }

def encode_client_input(dx, dy):
    return struct.pack(">q", dx) + struct.pack(">q", dy)

def parse_state_diff(payload):
    if len(payload) < 2:
        return {}

    count = struct.unpack(">H", payload[0:2])[0]
    offset = 2
    states = {}

    for _ in range(count):
        conn_id = struct.unpack(">Q", payload[offset:offset+8])[0]
        offset += 8

        posX = struct.unpack(">q", payload[offset:offset+8])[0]
        offset += 8

        posY = struct.unpack(">q", payload[offset:offset+8])[0]
        offset += 8

        states[conn_id] = (posX, posY)

    return states
