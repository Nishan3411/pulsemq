"""Binary encoding described in docs/PROTOCOL.md."""

from __future__ import annotations

import struct


class Writer:
    def __init__(self) -> None:
        self._parts: list[bytes] = []

    def u8(self, v: int) -> "Writer":
        return self._pack(">B", v)

    def u16(self, v: int) -> "Writer":
        return self._pack(">H", v)

    def u32(self, v: int) -> "Writer":
        return self._pack(">I", v)

    def u64(self, v: int) -> "Writer":
        return self._pack(">Q", v)

    def i32(self, v: int) -> "Writer":
        return self._pack(">i", v)

    def i64(self, v: int) -> "Writer":
        return self._pack(">q", v)

    def string(self, s: str) -> "Writer":
        b = s.encode("utf-8")
        if len(b) > 0xFFFF:
            raise ValueError("string is longer than 65535 bytes")
        self._parts.append(struct.pack(">H", len(b)) + b)
        return self

    def blob(self, b: bytes | None) -> "Writer":
        if b is None:
            return self.i32(-1)
        self._parts.append(struct.pack(">i", len(b)))
        self._parts.append(b)
        return self

    def _pack(self, fmt: str, v: int) -> "Writer":
        self._parts.append(struct.pack(fmt, v))
        return self

    def bytes(self) -> bytes:
        return b"".join(self._parts)


class Reader:
    def __init__(self, data: bytes) -> None:
        self._data = data
        self._pos = 0

    def _take(self, n: int) -> bytes:
        end = self._pos + n
        if n < 0 or end > len(self._data):
            raise ValueError("malformed reply")
        out = self._data[self._pos : end]
        self._pos = end
        return out

    def _unpack(self, fmt: str, n: int) -> int:
        return struct.unpack(fmt, self._take(n))[0]

    def u8(self) -> int:
        return self._take(1)[0]

    def u16(self) -> int:
        return self._unpack(">H", 2)

    def u32(self) -> int:
        return self._unpack(">I", 4)

    def u64(self) -> int:
        return self._unpack(">Q", 8)

    def i32(self) -> int:
        return self._unpack(">i", 4)

    def i64(self) -> int:
        return self._unpack(">q", 8)

    def string(self) -> str:
        return self._take(self.u16()).decode("utf-8")

    def blob(self) -> bytes | None:
        n = self.i32()
        return None if n == -1 else self._take(n)
