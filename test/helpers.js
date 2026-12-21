import fs from 'fs'

/**
 * Read file and parse as JSON
 *
 * @param {string} filePath
 * @returns {any}
 */
export function fileToJson(filePath) {
  const buffer = fs.readFileSync(filePath)
  return JSON.parse(buffer.toString())
}

/**
 * Make a DataReader from bytes
 *
 * @import {DataReader} from '../src/types.js'
 * @param {number[]} bytes
 * @returns {DataReader}
 */
export function reader(bytes) {
  return { view: new DataView(new Uint8Array(bytes).buffer), offset: 0 }
}

/**
 * Writes a DECIMAL's unscaled integer and scale as an exact decimal string
 *
 * @param {bigint} unscaled
 * @param {number} scale
 * @returns {string}
 */
export function decimalString(unscaled, scale) {
  const sign = unscaled < 0n ? '-' : ''
  const digits = (unscaled < 0n ? -unscaled : unscaled).toString().padStart(scale + 1, '0')
  return scale ? `${sign}${digits.slice(0, -scale)}.${digits.slice(-scale)}` : sign + digits
}

/**
 * Wraps an AsyncBuffer to count the number of fetches made
 *
 * @import {AsyncBuffer} from '../src/types.js'
 * @param {AsyncBuffer} asyncBuffer
 * @returns {AsyncBuffer & {fetches: number, bytes: number}}
 */
export function countingBuffer(asyncBuffer) {
  return {
    ...asyncBuffer,
    fetches: 0,
    bytes: 0,
    slice(start, end) {
      this.fetches++
      this.bytes += (end ?? asyncBuffer.byteLength) - start
      return asyncBuffer.slice(start, end)
    },
  }
}
