import { describe, expect, it } from 'vitest'
import { DEFAULT_PARSERS, convert, parseDecimal, parseFloat16 } from '../src/convert.js'
import { decimalString } from './helpers.js'

/**
 * @import {ColumnDecoder, SchemaElement} from '../src/types.js'
 */

describe('convert function', () => {
  const name = 'name'
  /** @type {ColumnDecoder} */
  const columnDecoder = {
    pathInSchema: [],
    type: 'BOOLEAN',
    element: { name },
    schemaPath: [],
    codec: 'UNCOMPRESSED',
    parsers: DEFAULT_PARSERS,
  }
  const encoder = new TextEncoder()

  it('returns the same data if converted_type is undefined', () => {
    const data = [1, 2, 3]
    const element = { name }
    expect(convert(data, { ...columnDecoder, element })).toEqual(data)
  })

  it('converts byte arrays to utf8', () => {
    const data = [encoder.encode('foo'), encoder.encode('bar')]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'UTF8' }
    expect(convert(data, { ...columnDecoder, element })).toEqual(['foo', 'bar'])
  })

  it('preserves leading U+FEFF in utf8 strings', () => {
    const strings = ['\uFEFF', '\uFEFFabc', 'a\uFEFFb', '\uFEFF\uFEFFx']
    const data = strings.map(str => encoder.encode(str))
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'UTF8' }
    expect(convert(data, { ...columnDecoder, element })).toEqual(strings)
  })

  it('converts byte arrays to utf8 default true', () => {
    const data = [encoder.encode('foo'), encoder.encode('bar')]
    /** @type {SchemaElement} */
    const element = { name, type: 'BYTE_ARRAY' }
    expect(convert(data, { ...columnDecoder, element })).toEqual(['foo', 'bar'])
  })

  it('preserves byte arrays utf8=false', () => {
    const data = [encoder.encode('foo'), encoder.encode('bar')]
    /** @type {SchemaElement} */
    const element = { name, type: 'BYTE_ARRAY' }
    expect(convert(data, { ...columnDecoder, element, utf8: false })).toEqual([
      new Uint8Array([102, 111, 111]), new Uint8Array([98, 97, 114]),
    ])
  })

  it('decodes geometry logical type with default parser', () => {
    const pointWkb = new Uint8Array([
      1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 128, 89, 64, 0, 0, 0, 0, 0, 0, 224,
      63,
    ])
    const data = [pointWkb]
    /** @type {SchemaElement} */
    const element = { name, type: 'BYTE_ARRAY', logical_type: { type: 'GEOMETRY' } }
    expect(convert(data, { ...columnDecoder, element })).toEqual([
      { type: 'Point', coordinates: [102, 0.5] },
    ])
  })

  it('decodes geography logical type with default parser', () => {
    const pointWkb = new Uint8Array([
      1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 128, 89, 64, 0, 0, 0, 0, 0, 0, 224,
      63,
    ])
    const data = [pointWkb]
    /** @type {SchemaElement} */
    const element = { name, type: 'BYTE_ARRAY', logical_type: { type: 'GEOGRAPHY' } }
    expect(convert(data, { ...columnDecoder, element })).toEqual([
      { type: 'Point', coordinates: [102, 0.5] },
    ])
  })

  it('converts numbers to DECIMAL', () => {
    const data = [100, 200]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'DECIMAL' }
    expect(convert(data, { ...columnDecoder, element })).toEqual([100, 200])
  })

  it('converts numbers to DECIMAL with scale', () => {
    const data = [100, 200]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'DECIMAL', scale: 2 }
    expect(convert(data, { ...columnDecoder, element })).toEqual([1, 2])
  })

  it('converts bigint to DECIMAL', () => {
    const data = [1000n, 2000n]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'DECIMAL' }
    expect(convert(data, { ...columnDecoder, element })).toEqual([1000, 2000])
  })

  it('converts bigint to DECIMAL with scale', () => {
    const data = [10n, 20n]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'DECIMAL', scale: 2 }
    expect(convert(data, { ...columnDecoder, element })).toEqual([0.1, 0.2])
  })

  it('converts byte arrays to DECIMAL', () => {
    const data = [new Uint8Array([0, 0, 0, 100]), new Uint8Array([0, 0, 0, 200])]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'DECIMAL', scale: 0 }
    expect(convert(data, { ...columnDecoder, element })).toEqual([100, 200])
  })

  it('converts byte array from issue #59 to DECIMAL', () => {
    const data = [new Uint8Array([18, 83, 137, 151, 156, 0])]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'DECIMAL', scale: 10, precision: 14 }
    expect(convert(data, { ...columnDecoder, element })).toEqual([2015])
  })

  it('converts numbers to DECIMAL without rounding error', () => {
    const data = [3, -3, 7]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'DECIMAL', scale: 1 }
    expect(convert(data, { ...columnDecoder, element })).toEqual([0.3, -0.3, 0.7])
  })

  it('converts bigint to DECIMAL without rounding error', () => {
    const data = [150000n, 10000n]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'DECIMAL', scale: 5 }
    expect(convert(data, { ...columnDecoder, element })).toEqual([1.5, 0.1])
  })

  it('converts byte arrays to DECIMAL without rounding error', () => {
    const data = [new Uint8Array([0, 115]), new Uint8Array([255, 141])]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'DECIMAL', scale: 2 }
    expect(convert(data, { ...columnDecoder, element })).toEqual([1.15, -1.15])
  })

  it('preserves subnormal DECIMAL values when the scale exceeds 308', () => {
    const positive = new Uint8Array(129)
    positive[128] = 1
    const negative = new Uint8Array(129).fill(255)
    /** @type {SchemaElement} */
    const element = { name, type: 'FIXED_LEN_BYTE_ARRAY', type_length: 129, converted_type: 'DECIMAL', precision: 310, scale: 309 }
    expect(convert([positive, negative], { ...columnDecoder, element })).toEqual([1e-309, -1e-309])
  })

  // 9876543210.123456789 as a DECIMAL(38,9)
  const decimal38 = new Uint8Array([0, 0, 0, 0, 0, 0, 0, 0, 0x89, 0x10, 0x87, 0xb8, 0xb0, 0x34, 0x71, 0x15])
  /** @type {SchemaElement} */
  const decimal38Element = { name, type: 'FIXED_LEN_BYTE_ARRAY', type_length: 16, converted_type: 'DECIMAL', precision: 38, scale: 9 }

  it('converts DECIMAL(38,9) to the nearest double by default', () => {
    expect(convert([decimal38], { ...columnDecoder, element: decimal38Element })).toEqual([9876543210.123457])
  })

  it('converts DECIMAL(38,9) exactly with decimalFromUnscaled', () => {
    const parsers = { ...DEFAULT_PARSERS, decimalFromUnscaled: decimalString }
    const negative = decimal38.map(byte => 255 - byte)
    negative[15] += 1 // two's complement
    expect(convert([decimal38, negative], { ...columnDecoder, element: decimal38Element, parsers }))
      .toEqual(['9876543210.123456789', '-9876543210.123456789'])
  })

  it('passes the unscaled integer of every DECIMAL physical type to decimalFromUnscaled', () => {
    const parsers = { ...DEFAULT_PARSERS, decimalFromUnscaled: (/** @type {bigint} */ unscaled, /** @type {number} */ scale) => [unscaled, scale] }
    /** @type {SchemaElement} */
    const int32 = { name, type: 'INT32', converted_type: 'DECIMAL', precision: 9, scale: 2 }
    /** @type {SchemaElement} */
    const int64 = { name, type: 'INT64', logical_type: { type: 'DECIMAL', precision: 18, scale: 9 } }
    /** @type {SchemaElement} */
    const byteArray = { name, type: 'BYTE_ARRAY', converted_type: 'DECIMAL', precision: 4, scale: 2 }
    expect(convert([-115], { ...columnDecoder, element: int32, parsers })).toEqual([[-115n, 2]])
    expect(convert([9007199254740993n], { ...columnDecoder, element: int64, parsers })).toEqual([[9007199254740993n, 9]])
    expect(convert([new Uint8Array([255, 141])], { ...columnDecoder, element: byteArray, parsers })).toEqual([[-115n, 2]])
    expect(convert([decimal38], { ...columnDecoder, element: decimal38Element, parsers })).toEqual([[9876543210123456789n, 9]])
  })

  it('converts epoch time to DATE', () => {
    const data = [1, 2] // days since epoch
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'DATE' }
    expect(convert(data, { ...columnDecoder, element })).toEqual([new Date(86400000), new Date(86400000 * 2)])
  })

  it('converts INT96 to DATE', () => {
    // from alltypes_plain.parquet
    const data = [45284764452596988585705472n, 45284764452597048585705472n]
    /** @type {SchemaElement} */
    const element = { name, type: 'INT96' }
    expect(convert(data, { ...columnDecoder, element })).toEqual([
      new Date('2009-03-01T00:00:00.000Z'), new Date('2009-03-01T00:01:00.000Z'),
    ])
  })

  it('converts epoch time to TIMESTAMP_MILLIS', () => {
    const data = [1716506900000n, 1716507000000n]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'TIMESTAMP_MILLIS' }
    expect(convert(data, { ...columnDecoder, element })).toEqual([
      new Date('2024-05-23T23:28:20.000Z'), new Date('2024-05-23T23:30:00.000Z'),
    ])
  })

  it('converts epoch time to TIMESTAMP_MICROS', () => {
    const data = [1716506900000000n, 1716507000000000n]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'TIMESTAMP_MICROS' }
    expect(convert(data, { ...columnDecoder, element })).toEqual([
      new Date('2024-05-23T23:28:20.000Z'), new Date('2024-05-23T23:30:00.000Z'),
    ])
  })

  it('parses strings to JSON', () => {
    const data = ['{"key": true}', '{"quay": 314}']
      .map(str => encoder.encode(str))
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'JSON' }
    expect(convert(data, { ...columnDecoder, element })).toEqual([{ key: true }, { quay: 314 }])
  })

  it('parses JSON with a leading BOM', () => {
    const data = [encoder.encode('\uFEFF{"key": true}')]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'JSON' }
    expect(convert(data, { ...columnDecoder, element })).toEqual([{ key: true }])
  })

  it('parses JSON with a custom jsonFromBytes parser', () => {
    const data = ['{"key": true}', '{"quay": 314}']
      .map(str => encoder.encode(str))
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'JSON' }
    const parsers = { ...DEFAULT_PARSERS, jsonFromBytes: () => 'custom' }
    expect(convert(data, { ...columnDecoder, element, parsers })).toEqual(['custom', 'custom'])
  })

  it('converts uint32 from Int32Array', () => {
    const data = new Int32Array([1, -1, 100])
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'UINT_32' }
    expect(convert(data, { ...columnDecoder, element })).toEqual(new Uint32Array([1, 4294967295, 100]))
  })

  it('converts uint32 with undefined (optional nulls)', () => {
    const data = [1, undefined, -3]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'UINT_32' }
    const result = convert(data, { ...columnDecoder, element })
    expect(result).toEqual([1, undefined, 4294967293])
  })

  it('converts uint64', () => {
    const data = [100n, -100n]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'UINT_64', repetition_type: 'REQUIRED' }
    expect(convert(data, { ...columnDecoder, element })).toEqual(new BigUint64Array([100n, 18446744073709551516n]))
  })

  it('converts to float16', () => {
    const data = [new Uint8Array([0x00, 0x3c]), new Uint8Array([0x00, 0x40])]
    /** @type {SchemaElement} */
    const element = { name, logical_type: { type: 'FLOAT16' } }
    expect(convert(data, { ...columnDecoder, element })).toEqual([1, 2])
  })

  it('converts timestamp with units', () => {
    const data = [1716506900000000n, 1716507000000000n]
    /** @type {SchemaElement} */
    const element = { name, logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'MICROS' } }
    expect(convert(data, { ...columnDecoder, element })).toEqual([
      new Date('2024-05-23T23:28:20.000Z'), new Date('2024-05-23T23:30:00.000Z'),
    ])
  })

  it('throws error for BSON conversion', () => {
    const data = [{}]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'BSON' }
    expect(() => convert(data, { ...columnDecoder, element }))
      .toThrow('parquet bson not supported')
  })

  it('throws error for INTERVAL conversion', () => {
    const data = [{}]
    /** @type {SchemaElement} */
    const element = { name, converted_type: 'INTERVAL' }
    expect(() => convert(data, { ...columnDecoder, element }))
      .toThrow('parquet interval not supported')
  })

  it('respects custom parsers - dateFromDays', () => {
    const data = [1, 2] // days since epoch
    /** @type {ColumnDecoder} */
    const cd = {
      ...columnDecoder,
      element: { name, converted_type: 'DATE' },
      parsers: {
        ...columnDecoder.parsers,
        dateFromDays: days => days,
      },
    }

    expect(convert(data, cd)).toEqual([ 1, 2 ])
  })

  it('respects custom parsers - timestampFromMilliseconds', () => {
    const data = [1716506900000n, 1716507000000n]
    /** @type {ColumnDecoder} */
    const cd = {
      ...columnDecoder,
      element: { name, converted_type: 'TIMESTAMP_MILLIS' },
      parsers: {
        ...columnDecoder.parsers,
        timestampFromMilliseconds: millis => Number(millis / 100000n),
      },
    }

    expect(convert(data, cd)).toEqual([ 17165069, 17165070 ])
  })

  it('floors pre-1970 sub-millisecond timestamps instead of truncating', () => {
    expect(DEFAULT_PARSERS.timestampFromMicroseconds(-1500n).getTime()).toBe(-2)
    expect(DEFAULT_PARSERS.timestampFromMicroseconds(-1n).getTime()).toBe(-1)
    expect(DEFAULT_PARSERS.timestampFromMicroseconds(-2000n).getTime()).toBe(-2)
    expect(DEFAULT_PARSERS.timestampFromMicroseconds(1500n).getTime()).toBe(1)
    expect(DEFAULT_PARSERS.timestampFromNanoseconds(-1500000n).getTime()).toBe(-2)
    expect(DEFAULT_PARSERS.timestampFromNanoseconds(-1n).getTime()).toBe(-1)
    expect(DEFAULT_PARSERS.timestampFromNanoseconds(1500000n).getTime()).toBe(1)
  })

  it('respects custom parsers - timestampFromMicroseconds', () => {
    const data = [1716506900000000n, 1716507000000000n]
    /** @type {ColumnDecoder} */
    const cd = {
      ...columnDecoder,
      element: { name, logical_type: { type: 'TIMESTAMP', isAdjustedToUTC: true, unit: 'MICROS' } },
      parsers: {
        ...columnDecoder.parsers,
        timestampFromMicroseconds: micros => Number(micros / 100000000n),
      },
    }

    expect(convert(data, cd)).toEqual([ 17165069, 17165070 ])
  })

  it('respects custom parsers - timestampFromNanoseconds', () => {
    // from alltypes_plain.parquet
    const data = [45284764452596988585705472n, 45284764452597048585705472n]
    /** @type {ColumnDecoder} */
    const cd = {
      ...columnDecoder,
      element: { name, type: 'INT96' },
      parsers: {
        ...columnDecoder.parsers,
        timestampFromNanoseconds: nanos => Number(nanos / 100000000000n),
      },
    }

    expect(convert(data, cd)).toEqual([ 12358656, 12358656 ])
  })

  it('respects custom parsers - stringFromBytes', () => {
    const decoder = new TextDecoder()
    const data = [encoder.encode('foo'), undefined]
    /** @type {ColumnDecoder} */
    const cd = {
      ...columnDecoder,
      element: { name, converted_type: 'UTF8' },
      parsers: {
        ...columnDecoder.parsers,
        stringFromBytes: bytes => bytes && `custom-${decoder.decode(bytes)}`,
      },
    }

    expect(convert(data, cd)).toEqual(['custom-foo', undefined])
  })

  it('converts UUID bytes to string', () => {
    const data = [new Uint8Array([
      0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4,
      0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00,
    ])]
    /** @type {SchemaElement} */
    const element = { name, type: 'FIXED_LEN_BYTE_ARRAY', logical_type: { type: 'UUID' } }
    expect(convert(data, { ...columnDecoder, element })).toEqual([
      '550e8400-e29b-41d4-a716-446655440000',
    ])
  })

  it('converts UUID with undefined value', () => {
    const data = [undefined]
    /** @type {SchemaElement} */
    const element = { name, type: 'FIXED_LEN_BYTE_ARRAY', logical_type: { type: 'UUID' } }
    expect(convert(data, { ...columnDecoder, element })).toEqual([undefined])
  })

  it('respects custom parsers - uuidFromBytes', () => {
    const data = [new Uint8Array([
      0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4,
      0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00,
    ])]
    /** @type {ColumnDecoder} */
    const cd = {
      ...columnDecoder,
      element: { name, type: 'FIXED_LEN_BYTE_ARRAY', logical_type: { type: 'UUID' } },
      parsers: {
        ...columnDecoder.parsers,
        uuidFromBytes: () => 'custom-uuid',
      },
    }
    expect(convert(data, cd)).toEqual(['custom-uuid'])
  })

  it('respects custom parsers - geometryFromBytes', () => {
    const pointWkb = new Uint8Array([
      1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 128, 89, 64, 0, 0, 0, 0, 0, 0, 224, 63,
    ])
    const data = [pointWkb]
    /** @type {ColumnDecoder} */
    const cd = {
      ...columnDecoder,
      element: { name, type: 'BYTE_ARRAY', logical_type: { type: 'GEOMETRY' } },
      parsers: {
        ...columnDecoder.parsers,
        geometryFromBytes: () => 'custom-geometry',
      },
    }

    expect(convert(data, cd)).toEqual(['custom-geometry'])
  })

  it('respects custom parsers - geographyFromBytes', () => {
    const pointWkb = new Uint8Array([
      1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 128, 89, 64, 0, 0, 0, 0, 0, 0, 224, 63,
    ])
    const data = [pointWkb]
    /** @type {ColumnDecoder} */
    const cd = {
      ...columnDecoder,
      element: { name, type: 'BYTE_ARRAY', logical_type: { type: 'GEOGRAPHY' } },
      parsers: {
        ...columnDecoder.parsers,
        geographyFromBytes: () => 'custom-geojson',
      },
    }

    expect(convert(data, cd)).toEqual(['custom-geojson'])
  })
})

describe('parseFloat16', () => {
  it('convert float16 numbers', () => {
    expect(parseFloat16(undefined)).toBe(undefined)
    expect(parseFloat16(new Uint8Array([0x00, 0xbc]))).toBe(-1)
    expect(parseFloat16(new Uint8Array([0x00, 0x00]))).toBe(0)
    expect(parseFloat16(new Uint8Array([0x00, 0x38]))).toBe(0.5)
    expect(parseFloat16(new Uint8Array([0x00, 0x3c]))).toBe(1)
    expect(parseFloat16(new Uint8Array([0x00, 0x40]))).toBe(2)
  })

  it('convert float16 -0', () => {
    expect(parseFloat16(new Uint8Array([0x00, 0x80]))).toBe(-0)
    expect(parseFloat16(new Uint8Array([0x00, 0x80]))).not.toBe(0)
  })

  it('convert float16 Infinity', () => {
    expect(parseFloat16(new Uint8Array([0x00, 0x7c]))).toBe(Infinity)
    expect(parseFloat16(new Uint8Array([0x00, 0xfc]))).toBe(-Infinity)
  })

  it('convert float16 NaN', () => {
    expect(parseFloat16(new Uint8Array([0x00, 0x7e]))).toBeNaN()
    expect(parseFloat16(new Uint8Array([0x01, 0x7e]))).toBeNaN()
  })

  it('convert float16 subnormal number', () => {
    expect(parseFloat16(new Uint8Array([0xff, 0x03])))
      .toBeCloseTo(2 ** -14 * (1023 / 1024), 5)
  })
})

describe('parseDecimal', () => {
  it('should return 0 for an empty Uint8Array', () => {
    const result = parseDecimal(new Uint8Array())
    expect(result).toBe(0)
  })

  it('should parse a single byte', () => {
    const result = parseDecimal(new Uint8Array([42]))
    expect(result).toBe(42)
  })

  it('should parse two bytes in big-endian order', () => {
    const result = parseDecimal(new Uint8Array([1, 0]))
    expect(result).toBe(256)
  })

  it('should parse three bytes', () => {
    const result = parseDecimal(new Uint8Array([1, 2, 3]))
    expect(result).toBe(66051)
  })

  it('should parse -1 as a 32-bit number', () => {
    const result = parseDecimal(new Uint8Array([255, 255, 255, 255]))
    expect(result).toBe(-1)
  })
})
