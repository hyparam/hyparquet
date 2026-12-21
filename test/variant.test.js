import fs from 'fs'
import { describe, expect, it } from 'vitest'
import { assembleColumn } from '../src/assemble.js'
import { DEFAULT_PARSERS } from '../src/convert.js'
import { parquetReadObjects } from '../src/index.js'
import { asyncBufferFromFile } from '../src/node.js'

/**
 * @import {SchemaTree} from '../src/types.js'
 */

/** @type {SchemaTree} */
const variantMetadataSchema = {
  path: ['variant', 'metadata'],
  element: {
    name: 'metadata',
    type: 'BYTE_ARRAY',
    repetition_type: 'REQUIRED',
  },
  children: [],
  count: 1,
}

/** @type {SchemaTree} */
const variantValueSchema = {
  path: ['variant', 'value'],
  element: {
    name: 'value',
    type: 'BYTE_ARRAY',
    repetition_type: 'REQUIRED',
  },
  children: [],
  count: 1,
}

/** @type {SchemaTree} */
const variantSchema = {
  path: ['variant'],
  element: {
    name: 'variant',
    repetition_type: 'REQUIRED',
    logical_type: { type: 'VARIANT' },
    num_children: 2,
  },
  children: [variantMetadataSchema, variantValueSchema],
  count: 3,
}

/**
 * Load and decode a variant from test fixture files.
 *
 * @param {string} name base name of the fixture (without extension)
 * @returns {any} decoded variant value
 */
function decodeFixture(name) {
  const metadataBytes = new Uint8Array(fs.readFileSync(`test/variant/${name}.metadata`))
  const valueBytes = new Uint8Array(fs.readFileSync(`test/variant/${name}.value`))

  return assembleVariants([metadataBytes], [valueBytes])[0]
}

/**
 * @param {Uint8Array[]} metadata
 * @param {Uint8Array[]} values
 * @returns {any[]} decoded variant values
 */
function assembleVariants(metadata, values) {
  // required leaves have no levels
  const levels = { skipped: 0, definitionLevels: new Uint8Array(0), repetitionLevels: new Uint8Array(0) }
  const columns = new Map([
    ['variant.metadata', { ...levels, data: [metadata] }],
    ['variant.value', { ...levels, data: [values] }],
  ])
  return assembleColumn(variantSchema, columns, DEFAULT_PARSERS, 0, values.length)
}

describe('variant decoding', () => {
  it('decodes object variants with dictionary metadata', () => {
    const metadata = Uint8Array.from([0x11, 0x01, 0x00, 0x03, 0x66, 0x6f, 0x6f])
    const value = Uint8Array.from([0x02, 0x01, 0x00, 0x00, 0x05, 0x14, 0x2a, 0x00, 0x00, 0x00])

    expect(assembleVariants([metadata], [value])).toEqual([{ foo: 42 }])
  })

  it('decodes primitive and array variants', () => {
    const metadata = Uint8Array.from([0x11, 0x00, 0x00])
    const stringValue = Uint8Array.from([0x09, 0x68, 0x69])
    const arrayValue = Uint8Array.from([
      0x03,
      0x02,
      0x00,
      0x05,
      0x09,
      0x14,
      0x01,
      0x00,
      0x00,
      0x00,
      0x0d,
      0x66,
      0x6f,
      0x6f,
    ])

    expect(assembleVariants([metadata, Uint8Array.from(metadata)], [stringValue, arrayValue]))
      .toEqual(['hi', [1, 'foo']])
  })
})

describe('variant strings with leading U+FEFF', () => {
  it('preserves leading U+FEFF in keys and string values', () => {
    // dictionary: ['\uFEFFk']
    const metadata = Uint8Array.from([0x11, 0x01, 0x00, 0x04, 0xef, 0xbb, 0xbf, 0x6b])
    // object { '\uFEFFk': '\uFEFFa' } with short string value
    const value = Uint8Array.from([0x02, 0x01, 0x00, 0x00, 0x05, 0x11, 0xef, 0xbb, 0xbf, 0x61])
    // long string '\uFEFFa'
    const longString = Uint8Array.from([0x40, 0x04, 0x00, 0x00, 0x00, 0xef, 0xbb, 0xbf, 0x61])

    expect(assembleVariants([metadata, metadata], [value, longString]))
      .toEqual([{ '\uFEFFk': '\uFEFFa' }, '\uFEFFa'])
  })
})

describe('variant binary encoding', () => {
  it('decodes primitive_null', () => {
    expect(decodeFixture('primitive_null')).toBe(null)
  })

  it('decodes primitive_int32', () => {
    expect(decodeFixture('primitive_int32')).toBe(123456)
  })

  it('decodes primitive_time as microseconds', () => {
    // TIME type returns BigInt microseconds since midnight
    // 12:33:54.123456 = 45234123456 microseconds
    expect(decodeFixture('primitive_time')).toBe(45234123456n)
  })

  it('decodes primitive_string (long UTF-8 with emojis)', () => {
    const result = decodeFixture('primitive_string')
    expect(result).toContain('This string is longer than 64 bytes')
    expect(result).toContain('\ud83d\udc22') // turtle emoji
  })

  it('decodes short_string', () => {
    expect(decodeFixture('short_string')).toBe('Less than 64 bytes (\u2764\ufe0f with utf8)')
  })

  it('decodes array_primitive', () => {
    expect(decodeFixture('array_primitive')).toEqual([2, 1, 5, 9])
  })

  it('decodes object_primitive', () => {
    const result = decodeFixture('object_primitive')
    expect(result).toHaveProperty('int_field', 1)
    expect(result).toHaveProperty('double_field')
    expect(result).toHaveProperty('boolean_true_field', true)
    expect(result).toHaveProperty('boolean_false_field', false)
    expect(result).toHaveProperty('string_field', 'Apache Parquet')
    expect(result).toHaveProperty('null_field', null)
    expect(result).toHaveProperty('timestamp_field')
  })

  it('decodes object_nested', () => {
    const result = decodeFixture('object_nested')
    expect(result).toHaveProperty('id', 1)
    expect(result).toHaveProperty('species')
    expect(result.species).toHaveProperty('name', 'lava monster')
    expect(result.species).toHaveProperty('population', 6789)
    expect(result).toHaveProperty('observation')
    expect(result.observation).toHaveProperty('location', 'In the Volcano')
  })

  it('decodes decimals without rounding error', () => {
    const metadata = Uint8Array.from([0x11, 0x00, 0x00])
    const decimal4 = Uint8Array.from([0x20, 0x01, 0x03, 0x00, 0x00, 0x00]) // 3, scale 1
    const decimal8 = Uint8Array.from([0x24, 0x05, 0xf0, 0x49, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00]) // 150000, scale 5
    const decimal16 = new Uint8Array(18)
    decimal16.set([0x28, 0x02, 0x73]) // 115, scale 2

    expect(assembleVariants([metadata, metadata, metadata], [decimal4, decimal8, decimal16]))
      .toEqual([0.3, 1.5, 1.15])
  })
})

describe('shredded variant', () => {
  it('reads shredded boolean variant', async () => {
    const file = await asyncBufferFromFile('test/files/shredded-bool.parquet')
    const rows = await parquetReadObjects({ file })
    expect(rows.length).toBe(1)
    expect(rows[0].var).toBe(true)
  })

  it('reads shredded int32 variant', async () => {
    const file = await asyncBufferFromFile('test/files/shredded-int.parquet')
    const rows = await parquetReadObjects({ file })
    expect(rows.length).toBe(1)
    expect(rows[0].var).toBe(12345)
  })

  it('reads shredded string array variant', async () => {
    const file = await asyncBufferFromFile('test/files/shredded-array.parquet')
    const rows = await parquetReadObjects({ file })
    expect(rows.length).toBe(1)
    expect(rows[0].var).toEqual(['comedy', 'drama'])
  })

  it('reads shredded object variant', async () => {
    // case-046: testShreddedObject
    const file = await asyncBufferFromFile('test/files/shredded-object.parquet')
    const rows = await parquetReadObjects({ file })
    expect(rows.length).toBe(1)
    expect(rows[0].var).toEqual({ a: null, b: '' })
  })

  it('reads nested shredded object variant', async () => {
    // case-044: testShreddedObjectWithinShreddedObject
    const file = await asyncBufferFromFile('test/files/shredded-nested-object.parquet')
    const rows = await parquetReadObjects({ file })
    expect(rows.length).toBe(1)
    expect(rows[0].var).toEqual({
      c: { a: 34, b: 'iceberg' },
      d: -0,
    })
  })

  it('reads partially shredded object variant', async () => {
    // case-134: testPartiallyShreddedObject
    const file = await asyncBufferFromFile('test/files/shredded-partial-object.parquet')
    const rows = await parquetReadObjects({ file })
    expect(rows.length).toBe(1)
    expect(rows[0].var.a).toBe(null)
    expect(rows[0].var.b).toBe('iceberg')
    expect(rows[0].var.d).toBeInstanceOf(Date)
    expect(rows[0].var.d.getTime()).toBe(new Date('2024-01-30').getTime())
  })

  it('falls back to binary value when shredded field type mismatches', async () => {
    // Per the Parquet variant shredding spec, when a shredded field's typed_value
    // is null but its value column holds a binary variant, the reader must decode
    // the binary value rather than returning null.
    //
    // Fixture written by DuckDB 1.5.2:
    //   COPY (SELECT {'count': 42}::VARIANT v UNION ALL
    //         SELECT {'count': 'not a number'}::VARIANT v)
    //   TO 'shredded-type-mismatch.parquet' (FORMAT PARQUET)
    // Schema: v (VARIANT) { metadata, value, typed_value { count { value, typed_value: INT32 } } }
    const file = await asyncBufferFromFile('test/files/shredded-type-mismatch.parquet')
    const rows = await parquetReadObjects({ file })
    expect(rows).toEqual([
      { v: { count: 42 } },
      { v: { count: 'not a number' } },
    ])
  })

  it('preserves absent shredded fields and typed timestamps', async () => {
    // Fixture written by DuckDB 1.5.2:
    //   COPY (SELECT {'event_type':'login','count':42}::VARIANT v UNION ALL
    //         SELECT {'event_type':'click'}::VARIANT v UNION ALL
    //         SELECT {'event_type':'purchase','count':NULL}::VARIANT v UNION ALL
    //         SELECT {'event_type':'timeout','d':TIMESTAMP '2024-01-15 10:30:00'}::VARIANT v)
    //   TO 'shredded-sparse-timestamp.parquet' (FORMAT PARQUET)
    // Schema: v (VARIANT) { metadata, value, typed_value {
    //   d { value, typed_value: TIMESTAMP_MICROS },
    //   count { value, typed_value: INT32 },
    //   event_type { value, typed_value: UTF8 }
    // } }
    const file = await asyncBufferFromFile('test/files/shredded-sparse-timestamp.parquet')
    const rows = await parquetReadObjects({ file })
    expect(rows).toEqual([
      { v: { count: 42, event_type: 'login' } },
      { v: { event_type: 'click' } },
      { v: { count: null, event_type: 'purchase' } },
      { v: { d: new Date('2024-01-15T10:30:00.000Z'), event_type: 'timeout' } },
    ])
  })

  it('merges unshredded fields of partially shredded objects inside an array', async () => {
    // case-126: testArrayWithNestedObject
    const file = await asyncBufferFromFile('test/files/shredded-array-partial-object.parquet')
    const rows = await parquetReadObjects({ file })
    expect(rows).toStrictEqual([
      { id: 1, var: [{ a: 1, b: 'comedy' }, { a: 2, b: 'drama' }] },
      { id: 2, var: [{ a: 3, b: 'action', c: 'str' }, { a: 4, b: 'horror', d: new Date('2024-01-30') }] },
    ])
  })

  it('leaves out shredded object fields whose value and typed_value are both null', async () => {
    // case-038: testShreddedObjectMissingTypedValue
    const missingTypedValue = await parquetReadObjects({ file: await asyncBufferFromFile('test/files/shredded-object-missing-typed-value.parquet') })
    expect(missingTypedValue).toStrictEqual([{ id: 1, var: { b: 'iceberg' } }])
    // case-130: testEmptyShreddedObject
    const empty = await parquetReadObjects({ file: await asyncBufferFromFile('test/files/shredded-empty-object.parquet') })
    expect(empty).toStrictEqual([{ id: 1, var: {} }])
    // case-133: testShreddedObjectMissingField
    const missingField = await parquetReadObjects({ file: await asyncBufferFromFile('test/files/shredded-object-missing-field.parquet') })
    expect(missingField).toStrictEqual([{ id: 1, var: { a: false } }])
    // case-083: testMixedRecords
    const mixed = await parquetReadObjects({ file: await asyncBufferFromFile('test/files/shredded-mixed-records.parquet') })
    expect(mixed).toStrictEqual([
      { id: 0, var: null },
      { id: 1, var: { c: { b: 'iceberg' } } },
      { id: 2, var: { c: 8, d: -0 } },
      { id: 3, var: { c: { a: 34, b: '' }, d: 0 } },
    ])
  })
})
