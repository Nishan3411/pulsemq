// Binary encoding described in docs/PROTOCOL.md.

export class Writer {
  #parts = [];

  #fixed(size, write) {
    const b = Buffer.allocUnsafe(size);
    write(b);
    this.#parts.push(b);
    return this;
  }
  u8(v) { return this.#fixed(1, (b) => b.writeUInt8(v)); }
  u16(v) { return this.#fixed(2, (b) => b.writeUInt16BE(v)); }
  u32(v) { return this.#fixed(4, (b) => b.writeUInt32BE(v)); }
  u64(v) { return this.#fixed(8, (b) => b.writeBigUInt64BE(BigInt(v))); }
  i32(v) { return this.#fixed(4, (b) => b.writeInt32BE(v)); }
  i64(v) { return this.#fixed(8, (b) => b.writeBigInt64BE(BigInt(v))); }
  string(s) {
    const b = Buffer.from(s, 'utf8');
    if (b.length > 0xffff) throw new RangeError('string is longer than 65535 bytes');
    this.u16(b.length);
    this.#parts.push(b);
    return this;
  }
  bytes(b) {
    if (b === null || b === undefined) return this.i32(-1);
    const data = typeof b === 'string' ? Buffer.from(b, 'utf8') : b;
    this.i32(data.length);
    this.#parts.push(data);
    return this;
  }
  list(items, write) {
    this.u32(items.length);
    for (const item of items) write(this, item);
    return this;
  }
  finish() { return Buffer.concat(this.#parts); }
}

export class Reader {
  #buf;
  #pos = 0;
  constructor(buf) { this.#buf = buf; }

  #take(n) {
    const at = this.#pos;
    if (n < 0 || at + n > this.#buf.length) throw new RangeError('malformed reply');
    this.#pos += n;
    return at;
  }
  u8() { return this.#buf.readUInt8(this.#take(1)); }
  u16() { return this.#buf.readUInt16BE(this.#take(2)); }
  u32() { return this.#buf.readUInt32BE(this.#take(4)); }
  u64() { return this.#buf.readBigUInt64BE(this.#take(8)); }
  i32() { return this.#buf.readInt32BE(this.#take(4)); }
  // Offsets and timestamps stay far below 2^53, so a plain number is exact.
  i64() { return Number(this.#buf.readBigInt64BE(this.#take(8))); }
  string() {
    const n = this.u16();
    const at = this.#take(n);
    return this.#buf.toString('utf8', at, at + n);
  }
  bytes() {
    const n = this.i32();
    if (n === -1) return null;
    const at = this.#take(n);
    return this.#buf.subarray(at, at + n);
  }
  list(read) {
    const n = this.u32();
    const out = [];
    for (let i = 0; i < n; i++) out.push(read(this));
    return out;
  }
}
