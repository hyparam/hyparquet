/**
 * @import {DataReader} from '../src/types.js'
 */

import { readVarInt, readZigZagBigInt } from './thrift.js'

/**
 * @param {DataReader} reader
 * @param {number} count number of values to read
 * @param {Int32Array | BigInt64Array} output
 */
export function deltaBinaryUnpack(reader, count, output) {
  if (output instanceof Int32Array) {
    deltaBinaryUnpackInt32(reader, count, output)
    return
  }
  const blockSize = readVarInt(reader)
  const miniblockPerBlock = readVarInt(reader)
  readVarInt(reader) // assert(=== count)
  let value = readZigZagBigInt(reader) // first value
  let outputIndex = 0
  output[outputIndex++] = value

  const valuesPerMiniblock = blockSize / miniblockPerBlock

  while (outputIndex < count) {
    // new block
    const minDelta = readZigZagBigInt(reader)
    const bitWidths = new Uint8Array(miniblockPerBlock)
    for (let i = 0; i < miniblockPerBlock; i++) {
      bitWidths[i] = reader.view.getUint8(reader.offset++)
    }

    for (let i = 0; i < miniblockPerBlock && outputIndex < count; i++) {
      // new miniblock
      const bitWidth = bitWidths[i]
      if (bitWidth) {
        // Miniblock data lengths are multiples of four bytes.
        let bitpackPos = 0
        let miniblockCount = valuesPerMiniblock
        if (bitWidth <= 32) {
          // Keep narrow residuals in the current 32-bit word, loading the
          // next word only when a residual starts in or spans it.
          const mask = 0xffffffff >>> (32 - bitWidth)
          let word = 0
          const end = reader.offset + valuesPerMiniblock * bitWidth / 8
          while (miniblockCount && outputIndex < count) {
            if (!bitpackPos) word = reader.view.getUint32(reader.offset, true)
            let bits = word >>> bitpackPos
            bitpackPos += bitWidth
            if (bitpackPos >= 32) {
              bitpackPos -= 32
              reader.offset += 4
              if (bitpackPos) {
                word = reader.view.getUint32(reader.offset, true)
                bits |= word << (bitWidth - bitpackPos)
              }
            }
            value += minDelta + BigInt((bits & mask) >>> 0)
            output[outputIndex++] = value
            miniblockCount--
          }
          reader.offset = end
          continue
        }
        const mask = (1n << BigInt(bitWidth)) - 1n
        while (miniblockCount && outputIndex < count) {
          let bits = BigInt(reader.view.getUint32(reader.offset, true) >>> bitpackPos) & mask // TODO: don't re-read value every time
          bitpackPos += bitWidth
          while (bitpackPos >= 32) {
            bitpackPos -= 32
            reader.offset += 4
            if (bitpackPos) {
              bits |= BigInt(reader.view.getUint32(reader.offset, true)) << BigInt(bitWidth - bitpackPos) & mask
            }
          }
          const delta = minDelta + bits
          value += delta
          output[outputIndex++] = value
          miniblockCount--
        }
        if (miniblockCount) {
          // consume leftover miniblock
          reader.offset += Math.ceil((miniblockCount * bitWidth + bitpackPos) / 8)
        }
      } else {
        for (let j = 0; j < valuesPerMiniblock && outputIndex < count; j++) {
          value += minDelta
          output[outputIndex++] = value
        }
      }
    }
  }
}

/**
 * Decode INT32 without BigInt arithmetic in the per-value loop.
 *
 * @param {DataReader} reader
 * @param {number} count
 * @param {Int32Array} output
 */
function deltaBinaryUnpackInt32(reader, count, output) {
  const blockSize = readVarInt(reader)
  const miniblockPerBlock = readVarInt(reader)
  readVarInt(reader)
  let value = readZigZagInt33(reader)
  let outputIndex = 0
  output[outputIndex++] = value
  const valuesPerMiniblock = blockSize / miniblockPerBlock
  const { view } = reader
  while (outputIndex < count) {
    const minDelta = readZigZagInt33(reader)
    const bitWidthsOffset = reader.offset
    let offset = bitWidthsOffset + miniblockPerBlock
    for (let i = 0; i < miniblockPerBlock && outputIndex < count; i++) {
      const bitWidth = view.getUint8(bitWidthsOffset + i)
      const end = offset + valuesPerMiniblock * bitWidth / 8
      let bitOffset = 0
      for (let j = 0; j < valuesPerMiniblock && outputIndex < count; j++) {
        let residual = 0
        let bitsRead = 0
        while (bitsRead < bitWidth) {
          const bitsToRead = Math.min(8 - bitOffset, bitWidth - bitsRead)
          // Residual bits at 32 and above vanish modulo 2^32.
          if (bitsRead < 32) {
            residual |= (view.getUint8(offset) >>> bitOffset & (1 << bitsToRead) - 1) << bitsRead
          }
          bitsRead += bitsToRead
          bitOffset += bitsToRead
          if (bitOffset === 8) {
            bitOffset = 0
            offset++
          }
        }
        // Parquet INT32 delta arithmetic wraps in two's complement.
        value = value + minDelta + residual | 0
        output[outputIndex++] = value
      }
      // Consume the entire padded miniblock, but not unused miniblock bodies.
      offset = end
    }
    reader.offset = offset
  }
}

/**
 * Read a zigzag varint modulo 2^32. INT32 deltas can need 33 bits, and so can
 * a UINT32 first value above INT32_MAX written as a 64-bit zigzag. readZigZag
 * truncates them, but only the low 32 bits of the decoded value matter.
 * readVarInt keeps the low 32 zigzag bits of a 5-byte varint; bit 32 is bit 4
 * of the fifth byte. Reusing readVarInt keeps the caller's hot loop fast.
 *
 * @param {DataReader} reader
 * @returns {number}
 */
function readZigZagInt33(reader) {
  const start = reader.offset
  const low = readVarInt(reader)
  const high = reader.offset - start === 5 ? reader.view.getUint8(start + 4) >>> 4 & 1 : 0
  return (low >>> 1 | high << 31) ^ -(low & 1)
}

/**
 * @param {DataReader} reader
 * @param {number} count
 * @param {Uint8Array[]} output
 */
export function deltaLengthByteArray(reader, count, output) {
  const lengths = new Int32Array(count)
  deltaBinaryUnpack(reader, count, lengths)
  for (let i = 0; i < count; i++) {
    output[i] = new Uint8Array(reader.view.buffer, reader.view.byteOffset + reader.offset, lengths[i])
    reader.offset += lengths[i]
  }
}

// Below this length a byte loop beats TypedArray.set and subarray.
const SHORT_COPY = 32

/**
 * @param {DataReader} reader
 * @param {number} count
 * @param {Uint8Array[]} output
 */
export function deltaByteArray(reader, count, output) {
  const prefixData = new Int32Array(count)
  deltaBinaryUnpack(reader, count, prefixData)
  const suffixData = new Int32Array(count)
  deltaBinaryUnpack(reader, count, suffixData)

  // Values that reuse a prefix are written back to back into one buffer and
  // returned as views of it: a page holds thousands of values, and a backing
  // buffer per value costs far more than the bytes copied into it.
  let sharedLength = 0
  for (let i = 0; i < count; i++) {
    const prefix = prefixData[i]
    if (prefix) sharedLength += prefix + suffixData[i]
  }
  const shared = new Uint8Array(sharedLength)
  const page = new Uint8Array(reader.view.buffer, reader.view.byteOffset, reader.view.byteLength)
  let write = 0
  let { offset } = reader
  for (let i = 0; i < count; i++) {
    const prefix = prefixData[i]
    const suffix = suffixData[i]
    if (prefix) {
      // copy from previous value
      const previous = output[i - 1]
      const value = shared.subarray(write, write + prefix + suffix)
      if (prefix < SHORT_COPY) {
        for (let j = 0; j < prefix; j++) value[j] = previous[j]
      } else {
        value.set(previous.subarray(0, prefix))
      }
      if (suffix < SHORT_COPY) {
        for (let j = 0; j < suffix; j++) value[prefix + j] = page[offset + j]
      } else {
        value.set(page.subarray(offset, offset + suffix), prefix)
      }
      output[i] = value
      write += prefix + suffix
    } else {
      output[i] = page.subarray(offset, offset + suffix)
    }
    offset += suffix
  }
  reader.offset = offset
}
