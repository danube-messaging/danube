#!/usr/bin/env python3
"""Minimal MQTT QoS 1 publisher, Python standard library only (no paho), for CI.

Plain TCP, TLS (--ca) or mTLS (--ca --cert --key); v3.1.1 by default, --v5 for 5.0.
Prints CONNACK=<code> and PUBACK=<code>, or what happened instead (closed, a TLS
error, not-mqtt). Exit code 0 only when the message was accepted (PUBACK 0).

  mqtt_pub.py HOST PORT TOPIC PAYLOAD [--ca F] [--cert F --key F]
              [--user U --password P] [--id CLIENT_ID] [--v5]
"""
import argparse
import socket
import ssl
import struct
import sys

a = argparse.ArgumentParser()
a.add_argument("host")
a.add_argument("port", type=int)
a.add_argument("topic")
a.add_argument("payload")
a.add_argument("--ca")
a.add_argument("--cert")
a.add_argument("--key")
a.add_argument("--user")
a.add_argument("--password")
a.add_argument("--id", default="mqtt-pub")
a.add_argument("--v5", action="store_true")
o = a.parse_args()


def utf8(s):
    b = s.encode()
    return struct.pack(">H", len(b)) + b


def remaining_length(n):
    out = b""
    while True:
        d, n = n % 128, n // 128
        out += bytes([d | (0x80 if n else 0)])
        if not n:
            return out


def packet(first, body):
    return bytes([first]) + remaining_length(len(body)) + body


def read_packet(sock):
    head = sock.recv(1)
    if not head:
        return None, None
    mult, n = 1, 0
    while True:
        b = sock.recv(1)
        if not b:
            return None, None
        n += (b[0] & 127) * mult
        mult *= 128
        if not b[0] & 128:
            break
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            break
        data += chunk
    return head[0], data


sock = socket.create_connection((o.host, o.port), timeout=10)
try:
    if o.ca:
        ctx = ssl.create_default_context(cafile=o.ca)
        if o.cert:
            ctx.load_cert_chain(o.cert, o.key)
        sock = ctx.wrap_socket(sock, server_hostname=o.host)
    flags = 0x02  # clean session
    if o.user is not None:
        flags |= 0x80
    if o.password is not None:
        flags |= 0x40
    body = utf8("MQTT") + bytes([5 if o.v5 else 4, flags]) + struct.pack(">H", 30)
    body += (b"\x00" if o.v5 else b"") + utf8(o.id)
    if o.user is not None:
        body += utf8(o.user)
    if o.password is not None:
        body += utf8(o.password)
    sock.sendall(packet(0x10, body))
    kind, data = read_packet(sock)
except (OSError, ssl.SSLError) as e:
    print(f"CONNACK=closed ({e.__class__.__name__}: {e})")
    sys.exit(2)
if kind is None:
    print("CONNACK=closed")
    sys.exit(2)
if kind != 0x20:
    print(f"CONNACK=not-mqtt (first byte 0x{kind:02x})")
    sys.exit(2)
print(f"CONNACK={data[1]}")
if data[1] != 0:
    sys.exit(1)

pub = utf8(o.topic) + struct.pack(">H", 1) + (b"\x00" if o.v5 else b"") + o.payload.encode()
try:
    sock.sendall(packet(0x32, pub))
    kind, data = read_packet(sock)
except socket.timeout:
    print("PUBACK=none")
    sys.exit(3)
except OSError:
    kind = None
if kind is None:
    print("PUBACK=closed")
    sys.exit(4)
if kind != 0x40:
    print(f"PUBACK=other (0x{kind:02x})")
    sys.exit(4)
code = data[2] if len(data) > 2 else 0
print(f"PUBACK={code}")
sys.exit(0 if code == 0 else 5)
