import { describe, expect, it } from 'vitest'
import { decompressPage } from '../src/datapage.js'

describe('decompressPage', () => {
  it('rejects snappy pages whose stream length does not match the header before allocating', () => {
    expect(() => decompressPage(new Uint8Array([1, 2, 3]), 100_000_000, 'SNAPPY', undefined))
      .toThrow('parquet decompressed page length 1 does not match header 100000000')
    expect(() => decompressPage(new Uint8Array([1, 2, 3]), Number.MAX_SAFE_INTEGER, 'SNAPPY', undefined))
      .toThrow(`parquet decompressed page length 1 does not match header ${Number.MAX_SAFE_INTEGER}`)
  })

  it('rejects a snappy stream longer than the page header', () => {
    expect(() => decompressPage(new Uint8Array([2]), 1, 'SNAPPY', undefined))
      .toThrow('parquet decompressed page length 2 does not match header 1')
  })

  it('rejects snappy pages with an invalid length header before allocating', () => {
    expect(() => decompressPage(new Uint8Array([]), Number.MAX_SAFE_INTEGER, 'SNAPPY', undefined))
      .toThrow('invalid snappy length header')
    expect(() => decompressPage(new Uint8Array([0xff]), Number.MAX_SAFE_INTEGER, 'SNAPPY', undefined))
      .toThrow('invalid snappy length header')
    expect(() => decompressPage(new Uint8Array([0x80, 0x80, 0x80, 0x80, 0x10]), Number.MAX_SAFE_INTEGER, 'SNAPPY', undefined))
      .toThrow('invalid snappy length header')
  })

  it('accepts an empty snappy page with zero compressed bytes', () => {
    expect(decompressPage(new Uint8Array([]), 0, 'SNAPPY', undefined)).toEqual(new Uint8Array([]))
  })
})
