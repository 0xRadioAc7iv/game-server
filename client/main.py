from packet import *

import pygame
import socket

WIDTH, HEIGHT = 1280, 720
FPS = 60
PLAYER_RADIUS = 10
MOVE_SPEED = 1000  # per frame input step

pygame.init()
WINDOW = pygame.display.set_mode((WIDTH, HEIGHT))
pygame.display.set_caption("UDP Game Client")

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.setblocking(False)
server_addr = ("localhost", 3000)

conn_id = 0
seq = 0

# Authoritative world state from server
players = {}  # conn_id -> (x, y)

def connectToServer():
    global conn_id

    print("Sending SYN...")
    pkt = build_packet(0, PK_SYN, 0)
    sock.sendto(pkt, server_addr)

    while True:
        try:
            data, _ = sock.recvfrom(1200)
        except BlockingIOError:
            continue

        packet = parse_packet(data)
        if packet and packet["pk_type"] == PK_SYNACK:
            conn_id = packet["conn_id"]
            print("Received SYNACK. ConnID:", conn_id)

            ack = build_packet(conn_id, PK_ACK, 0)
            sock.sendto(ack, server_addr)

            print("Connection established.")
            return

def disconnect():
    pkt = build_packet(conn_id, PK_DISCONNECT, 0)
    sock.sendto(pkt, server_addr)
    print("Server disconnected")

def send_input(dx, dy):
    global seq
    if conn_id == 0:
        return

    seq += 1
    payload = encode_client_input(dx, dy)
    pkt = build_packet(conn_id, PK_INPUT, seq, payload)
    sock.sendto(pkt, server_addr)


def receive_packets():
    global players

    while True:
        try:
            data, _ = sock.recvfrom(1200)
        except BlockingIOError:
            break

        packet = parse_packet(data)
        if not packet:
            continue

        if packet["pk_type"] == PK_STATE:
            states = parse_state_diff(packet["payload"])

            # Update authoritative world
            for cid, (x, y) in states.items():
                players[cid] = (x, y)

def gameLoop():
    running = True
    clock = pygame.time.Clock()

    while running:
        clock.tick(FPS)

        dx = 0
        dy = 0

        # Events
        for event in pygame.event.get():
            if event.type == pygame.QUIT:
                running = False

        # Keyboard input
        keys = pygame.key.get_pressed()

        if keys[pygame.K_ESCAPE]:
            running = False

        if keys[pygame.K_a]:
            dx -= MOVE_SPEED
        if keys[pygame.K_d]:
            dx += MOVE_SPEED
        if keys[pygame.K_w]:
            dy -= MOVE_SPEED
        if keys[pygame.K_s]:
            dy += MOVE_SPEED

        # Send input to server
        if dx != 0 or dy != 0:
            send_input(dx, dy)

        # Receive state updates
        receive_packets()

        # Render
        WINDOW.fill((20, 20, 20))

        for cid, (x, y) in players.items():
            # Center world in screen
            screen_x = WIDTH // 2 + int(x)
            screen_y = HEIGHT // 2 + int(y)

            if cid == conn_id:
                color = (0, 200, 255)  # local player
            else:
                color = (200, 200, 200)

            pygame.draw.circle(WINDOW, color, (screen_x, screen_y), PLAYER_RADIUS)

        pygame.display.flip()

    pygame.quit()

def main():
    connectToServer()
    gameLoop()
    disconnect()

if __name__ == "__main__":
    main()
