import fs from 'fs'
import { describe, expect, it } from 'vitest'
import { DEFAULT_PARSERS } from '../src/convert.js'
import { convertMetadata } from '../src/metadata.js'
import { parquetMetadata, parquetMetadataAsync, toJson } from '../src/index.js'
import { asyncBufferFromFile } from '../src/node.js'
import { decimalString, fileToJson } from './helpers.js'

const files = fs.readdirSync('test/files').filter(f => f.endsWith('.parquet'))

describe('convertMetadata', () => {
  it('decodes BYTE_ARRAY decimal bounds as signed, scaled numbers', () => {
    expect(convertMetadata(Uint8Array.of(123), {
      name: 'x', type: 'BYTE_ARRAY', logical_type: { type: 'DECIMAL', scale: 2, precision: 4 },
    }, DEFAULT_PARSERS)).toBe(1.23)
    expect(convertMetadata(Uint8Array.of(0x85), {
      name: 'x', type: 'BYTE_ARRAY', converted_type: 'DECIMAL', scale: 2, precision: 4,
    }, DEFAULT_PARSERS)).toBe(-1.23)
  })

  it('decodes decimal bounds with decimalFromUnscaled', async () => {
    const parsers = { ...DEFAULT_PARSERS, decimalFromUnscaled: decimalString }
    expect(convertMetadata(Uint8Array.of(0x85), {
      name: 'x', type: 'BYTE_ARRAY', converted_type: 'DECIMAL', scale: 2, precision: 4,
    }, parsers)).toBe('-1.23')
    expect(convertMetadata(Uint8Array.of(0x85, 0xff, 0xff, 0xff), {
      name: 'x', type: 'INT32', converted_type: 'DECIMAL', scale: 2, precision: 9,
    }, parsers)).toBe('-1.23')
    const arrayBuffer = await (await asyncBufferFromFile('test/files/issue115decimal.parquet')).slice(0)
    const { statistics } = parquetMetadata(arrayBuffer, { parsers }).row_groups[0].columns[0].meta_data ?? {}
    expect([statistics?.min_value, statistics?.max_value]).toEqual(['-12345.67', '-12345.67'])
  })
})

describe('parquetMetadata', () => {
  files.forEach(file => {
    it(`parse metadata from ${file}`, async () => {
      const asyncBuffer = await asyncBufferFromFile(`test/files/${file}`)
      const arrayBuffer = await asyncBuffer.slice(0)
      // stringify and parse to make legal json (Infinity, etc)
      const result = JSON.parse(JSON.stringify(toJson(parquetMetadata(arrayBuffer))))
      const base = file.replace('.parquet', '')
      const expected = fileToJson(`test/files/${base}.metadata.json`)
      expect(result, JSON.stringify(result, null, 2)).toEqual(expected)
    })
  })

  it('parses a Uint8Array view at a non-zero offset', async () => {
    const asyncBuffer = await asyncBufferFromFile('test/files/alpha.parquet')
    const arrayBuffer = await asyncBuffer.slice(0)
    const padded = new Uint8Array(arrayBuffer.byteLength + 16).fill(0xff)
    padded.set(new Uint8Array(arrayBuffer), 8)
    const bytes = padded.subarray(8, 8 + arrayBuffer.byteLength)
    const expected = fileToJson('test/files/alpha.metadata.json')
    expect(toJson(parquetMetadata(bytes))).toEqual(expected)
  })

  it('preserves leading U+FEFF in schema names and key-value metadata', () => {
    const footer = [
      0x15, 0x02, // version 1
      0x19, 0x1c, // schema list of 1 struct
      0x48, 0x07, 0xef, 0xbb, 0xbf, 0x72, 0x6f, 0x6f, 0x74, // name '\uFEFFroot'
      0x15, 0x00, // num_children 0
      0x00,
      0x16, 0x00, // num_rows 0
      0x19, 0x0c, // row_groups empty
      0x19, 0x1c, // key_value_metadata list of 1 struct
      0x18, 0x04, 0xef, 0xbb, 0xbf, 0x6b, // key '\uFEFFk'
      0x18, 0x04, 0xef, 0xbb, 0xbf, 0x76, // value '\uFEFFv'
      0x00,
      0x00,
    ]
    const bytes = Uint8Array.from([
      0x50, 0x41, 0x52, 0x31, // PAR1
      ...footer,
      footer.length, 0x00, 0x00, 0x00,
      0x50, 0x41, 0x52, 0x31, // PAR1
    ])
    const metadata = parquetMetadata(bytes.buffer)
    expect(metadata.schema[0].name).toBe('\uFEFFroot')
    expect(metadata.key_value_metadata).toEqual([{ key: '\uFEFFk', value: '\uFEFFv' }])
  })

  it('throws for arrayBuffer undefined', () => {
    // @ts-expect-error testing invalid input
    expect(() => parquetMetadata(undefined)).toThrow('parquet expected ArrayBuffer')
  })

  it('throws for a too short file', () => {
    const arrayBuffer = new ArrayBuffer(0)
    expect(() => parquetMetadata(arrayBuffer)).toThrow('parquet file is too short')
  })

  it('throws for invalid metadata length', () => {
    const arrayBuffer = new ArrayBuffer(12)
    const view = new DataView(arrayBuffer)
    view.setUint32(0, 0x31524150, true) // magic number PAR1
    view.setUint32(4, 1000, true) // 1000 bytes exceeds buffer
    view.setUint32(8, 0x31524150, true) // magic number PAR1
    expect(() => parquetMetadata(arrayBuffer))
      .toThrow('parquet metadata length 1000 exceeds available buffer 4')
  })

  it('throws for invalid magic number', () => {
    const arrayBuffer = new ArrayBuffer(8)
    expect(() => parquetMetadata(arrayBuffer))
      .toThrow('parquet file invalid (footer != PAR1)')
  })

  it('throws for invalid metadata length', () => {
    const { buffer } = new Uint8Array([255, 255, 255, 255, 80, 65, 82, 49])
    expect(() => parquetMetadata(buffer))
      .toThrow('parquet metadata length 4294967295 exceeds available buffer 0')
  })
})

describe('parquetMetadataAsync', () => {
  files.forEach(file => {
    it(`parse metadata async from ${file}`, async () => {
      const asyncBuffer = await asyncBufferFromFile(`test/files/${file}`)
      const result = await parquetMetadataAsync(asyncBuffer)
      const base = file.replace('.parquet', '')
      const expected = fileToJson(`test/files/${base}.metadata.json`)
      expect(JSON.parse(JSON.stringify(toJson(result)))).toEqual(expected)
    })
  })

  it('throws for asyncBuffer undefined', async () => {
    const arrayBuffer = undefined
    // @ts-expect-error testing invalid input
    await expect(parquetMetadataAsync(arrayBuffer)).rejects
      .toThrow('parquet expected AsyncBuffer')
  })

  it('throws for invalid magic number', async () => {
    const { buffer } = new Uint8Array([255, 255, 255, 255, 255, 255, 255, 255])
    await expect(parquetMetadataAsync(buffer)).rejects
      .toThrow('parquet file invalid (footer != PAR1)')
  })

  it('throws for invalid metadata length', async () => {
    const { buffer } = new Uint8Array([255, 255, 255, 255, 80, 65, 82, 49])
    await expect(parquetMetadataAsync(buffer)).rejects
      .toThrow('parquet metadata length 4294967295 exceeds available buffer 0')
  })
})
