/**
 * @import {DataReader, ThriftObject, ThriftType} from '../src/types.js'
 */

// TCompactProtocol types
const STOP = 0
const TRUE = 1
const FALSE = 2
const BYTE = 3
const I16 = 4
const I32 = 5
const I64 = 6
const DOUBLE = 7
const BINARY = 8
const LIST = 9
const STRUCT = 12

// Max nesting of structs and lists, same as the default in Apache Thrift.
// Parquet's own structures nest at most 8 deep.
const MAX_DEPTH = 64

// Precomputed keys for the field ids parquet uses, to avoid building a string per field
/** @type {`field_${number}`[]} */
const FIELD_NAMES = []
for (let i = 0; i < 32; i++) FIELD_NAMES.push(`field_${i}`)

/**
 * Parse TCompactProtocol
 *
 * @param {DataReader} reader
 * @returns {{ [key: `field_${number}`]: any }}
 */
export function deserializeTCompactProtocol(reader) {
  return readStruct(reader, 1)
}

/**
 * Read the fields of a struct until STOP
 *
 * @param {DataReader} reader
 * @param {number} depth nesting depth of this struct
 * @returns {ThriftObject}
 */
function readStruct(reader, depth) {
  /** @type {ThriftObject} */
  const value = {}
  let fid = 0

  while (true) {
    if (reader.offset >= reader.view.byteLength) throw new Error('thrift struct ended without STOP')
    // Parse each field based on its type and add to the result object
    const byte = reader.view.getUint8(reader.offset++)
    const type = byte & 0x0f
    if (type === STOP) break
    const delta = byte >> 4
    fid = delta ? fid + delta : readZigZag(reader)
    value[FIELD_NAMES[fid] ?? `field_${fid}`] = readElement(reader, type, depth)
  }

  return value
}

/**
 * Read a single element based on its type
 *
 * @param {DataReader} reader
 * @param {number} type
 * @param {number} depth nesting depth of the enclosing struct or list
 * @returns {ThriftType}
 */
function readElement(reader, type, depth) {
  if ((type === STRUCT || type === LIST) && ++depth > MAX_DEPTH) {
    throw new Error(`thrift nesting exceeds max depth ${MAX_DEPTH}`)
  }
  switch (type) {
  case TRUE:
    return true
  case FALSE:
    return false
  case BYTE:
    return reader.view.getInt8(reader.offset++)
  case I16:
  case I32:
    return readZigZag(reader)
  case I64:
    return readZigZagBigInt(reader)
  case DOUBLE: {
    const value = reader.view.getFloat64(reader.offset, true)
    reader.offset += 8
    return value
  }
  case BINARY: {
    const stringLength = readVarInt(reader)
    if (reader.offset + stringLength > reader.view.byteLength) {
      throw new Error(`thrift binary length ${stringLength} exceeds remaining ${reader.view.byteLength - reader.offset} bytes`)
    }
    const strBytes = new Uint8Array(reader.view.buffer, reader.view.byteOffset + reader.offset, stringLength)
    reader.offset += stringLength
    return strBytes
  }
  case LIST: {
    const byte = reader.view.getUint8(reader.offset++)
    const elemType = byte & 0x0f
    let listSize = byte >> 4
    if (listSize === 15) {
      listSize = readVarInt(reader)
    }
    const boolType = elemType === TRUE || elemType === FALSE
    const values = new Array(listSize)
    for (let i = 0; i < listSize; i++) {
      values[i] = boolType ? readElement(reader, BYTE, depth) === 1 : readElement(reader, elemType, depth)
    }
    return values
  }
  case STRUCT:
    return readStruct(reader, depth)
  default:
    // MAP, SET, UUID not used by parquet
    throw new Error(`thrift unhandled type: ${type}`)
  }
}

/**
 * Read varint aka Unsigned LEB128.
 *
 * @param {DataReader} reader
 * @returns {number}
 */
export function readVarInt(reader) {
  let result = 0
  let shift = 0
  while (true) {
    // Read groups of 7 low bits until high bit is 0
    const byte = reader.view.getUint8(reader.offset++)
    result |= (byte & 0x7f) << shift
    if (!(byte & 0x80)) {
      return result
    }
    shift += 7
  }
}

/**
 * Read a zigzag number.
 * Zigzag folds positive and negative numbers into the positive number space.
 *
 * @param {DataReader} reader
 * @returns {number}
 */
export function readZigZag(reader) {
  const zigzag = readVarInt(reader)
  return zigzag >>> 1 ^ -(zigzag & 1)
}

/**
 * Read a zigzag bigint.
 *
 * @param {DataReader} reader
 * @returns {bigint}
 */
export function readZigZagBigInt(reader) {
  const { view } = reader
  // Fast path: a varint of up to 4 bytes (28 bits) fits in int32 arithmetic
  let result = 0
  let shift = 0
  while (shift < 28) {
    const byte = view.getUint8(reader.offset++)
    result |= (byte & 0x7f) << shift
    if (!(byte & 0x80)) return BigInt(result >>> 1 ^ -(result & 1))
    shift += 7
  }
  // Slow path: continue the varint in bigint arithmetic
  let zigzag = BigInt(result)
  let bigShift = 28n
  while (true) {
    const byte = view.getUint8(reader.offset++)
    zigzag |= BigInt(byte & 0x7f) << bigShift
    if (!(byte & 0x80)) break
    bigShift += 7n
  }
  return zigzag >> 1n ^ -(zigzag & 1n)
}
