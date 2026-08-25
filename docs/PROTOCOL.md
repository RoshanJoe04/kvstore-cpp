# KV Store Wire Protocol (version 0x01)

Binary request/response protocol for the KV store. All multi-byte integers are
big-endian (network byte order). The protocol is deliberately length-prefixed
so that a frame can be split across arbitrary `read()` boundaries and multiple
frames can be coalesced into a single `read()`.

## Magic and version

Every request (and response) starts with:

| byte | value | meaning          |
|------|-------|------------------|
| 0    | 0xA5  | magic            |
| 1    | 0x01  | protocol version |

A frame with the wrong magic or version is unrecoverable: the connection is
closed. There is no out-of-band resynchronization.

## Request framing

```
offset  size  field        meaning
------  ----  -----------  ------------------------------------------------
  0      1    magic        0xA5
  1      1    version      0x01
  2      1    opcode       see Opcodes below
  3      4    flags        request flags, big-endian uint32 (reserved)
  7      4    key_len      key length, big-endian uint32
 11      4    value_len    value length, big-endian uint32
 15   key_len  key         raw key bytes
 15+key_len
        value_len  value   raw value bytes
```

The header is exactly 15 bytes. Both key and value are arbitrary binary,
including empty strings (a zero-length key is legal at the transport level;
whether the server accepts it is a server policy). All length fields are
validated against the configured per-connection maximums *before* any buffer
for the payload is allocated; a length claim above the limit is treated as a
fatal protocol error and the connection is closed.

## Response framing

```
offset  size  field        meaning
------  ----  -----------  ------------------------------------------------
  0      1    magic        0xA5
  1      1    status       0 = OK, 1 = not found, 2 = error
  2      4    value_len    value length, big-endian uint32
  6   value_len  value     payload (error message for status 2)
```

The response header is exactly 6 bytes. A status-2 (error) response carries a
human-readable error message as its value.

## Opcodes

| value | name  | request                    | response value            |
|-------|-------|----------------------------|---------------------------|
| 1     | GET   | key in key field           | stored value, or Not Found |
| 2     | SET   | key + value                | empty on OK                |
| 3     | DEL   | key in key field           | empty on OK / Not Found    |
| 4     | PING  | (empty)                    | empty on OK                |
| 5     | STATS | (empty)                    | server statistics (text)   |
| 6     | QUIT  | (empty)                    | empty on OK; server closes |

Values of opcode outside 1..6 are rejected at parse time.

## Status codes

| value | name       | meaning                                  |
|-------|------------|------------------------------------------|
| 0     | OK         | operation succeeded                      |
| 1     | NOT_FOUND  | GET/DEL on a missing key                 |
| 2     | ERROR      | operation failed; value is error message |

## Parser behavior

`FrameParser` is an incremental stream parser:

- `append()` buffers bytes exactly as read from the socket.
- `next()` returns the next complete request as views into the parser buffer
  (no copies). It returns only fully-received frames; a partial frame is
  returned later once the rest of its bytes arrive.
- Multiple frames in one `append()` are returned by repeated `next()` calls.
- On a definitive violation (bad magic/version/opcode, or over-limit length)
  the parser latches an error state and will never parse again; the owning
  connection must be closed.
- `discard_consumed()` drops bytes already handed out to the caller, keeping
  the buffer bounded for long-lived connections.

## Encodings

- `encode_request`, `encode_response`: append the encoded frame to a
  `std::vector<char>` (used by the server when replying and by clients when
  issuing requests / checking test vectors).
- `decode_response`: parse one response out of a client-side receive buffer;
  reports `incomplete` for a partial frame and sets `consumed` to the number
  of bytes that made up the frame.