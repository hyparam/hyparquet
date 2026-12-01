import { describe, expect, it } from 'vitest'
import { parquetHeader, readColumn, readPage } from '../src/column.js'
import { DEFAULT_PARSERS } from '../src/convert.js'
import { parquetMetadata } from '../src/index.js'
import { asyncBufferFromFile } from '../src/node.js'
import { getSchemaPath } from '../src/schema.js'

const values = [null, 1, -2, NaN, 0, -1, -0, 2]

describe('readColumn', () => {
  it.for([
    { selectEnd: Infinity, expected: [values] },
    { selectEnd: 2, expected: [values] }, // readColumn does not truncate
    { selectEnd: 0, expected: [] },
  ])('readColumn with rowGroupEnd %p', async ({ selectEnd, expected }) => {
    const testFile = 'test/files/float16_nonzeros_and_nans.parquet'
    const file = await asyncBufferFromFile(testFile)
    const arrayBuffer = await file.slice(0)
    const metadata = parquetMetadata(arrayBuffer)

    const column = metadata.row_groups[0].columns[0]
    if (!column.meta_data) throw new Error(`No column metadata for ${testFile}`)
    const { startByte, endByte } = getChunkPlan(column.meta_data)
    const columnArrayBuffer = arrayBuffer.slice(startByte, endByte)
    const schemaPath = getSchemaPath(metadata.schema, column.meta_data?.path_in_schema ?? [])
    const reader = { view: new DataView(columnArrayBuffer), offset: 0 }
    const columnDecoder = {
      pathInSchema: column.meta_data.path_in_schema,
      type: column.meta_data.type,
      element: schemaPath[schemaPath.length - 1].element,
      schemaPath,
      parsers: DEFAULT_PARSERS,
      codec: column.meta_data.codec,
    }
    const rowGroupSelect = {
      groupStart: 0,
      selectStart: 0,
      selectEnd,
      groupRows: expected.length,
    }

    const result = readColumn(reader, rowGroupSelect, columnDecoder)
    expect(result.data).toEqual(expected)
  })

  it('readColumn should return a typed array', async () => {
    const testFile = 'test/files/datapage_v2.snappy.parquet'
    const file = await asyncBufferFromFile(testFile)
    const arrayBuffer = await file.slice(0)
    const metadata = parquetMetadata(arrayBuffer)

    const column = metadata.row_groups[0].columns[1] // second column
    if (!column.meta_data) throw new Error(`No column metadata for ${testFile}`)
    const { startByte, endByte } = getChunkPlan(column.meta_data)
    const columnArrayBuffer = arrayBuffer.slice(startByte, endByte)
    const schemaPath = getSchemaPath(metadata.schema, column.meta_data?.path_in_schema ?? [])
    const reader = { view: new DataView(columnArrayBuffer), offset: 0 }
    const columnDecoder = {
      pathInSchema: column.meta_data.path_in_schema,
      type: column.meta_data.type,
      element: schemaPath[schemaPath.length - 1].element,
      schemaPath,
      parsers: DEFAULT_PARSERS,
      codec: column.meta_data.codec,
    }
    const rowGroupSelect = {
      groupStart: 0,
      selectStart: 0,
      selectEnd: Infinity,
      groupRows: Number(column.meta_data.num_values),
    }

    const { data } = readColumn(reader, rowGroupSelect, columnDecoder)
    expect(data[0]).toBeInstanceOf(Int32Array)
  })

  it('streams complete v1 rows and preserves deep levels across pages', () => {
    /** @type {SchemaElement[]} */
    const schema = [{ name: 'root', num_children: 1 }]
    const pathInSchema = []
    for (let i = 0; i < 256; i++) {
      const name = String(i)
      pathInSchema.push(name)
      schema.push(i === 255
        ? { name, repetition_type: 'REPEATED', type: 'INT32' }
        : { name, repetition_type: 'REPEATED', num_children: 1 })
    }
    /**
     * @param {number[]} reps
     * @param {number} first
     * @returns {number[]}
     */
    function page(reps, first) {
      // Two RLE runs for repetition, one run at definition level 256, two plain ints.
      const payload = [6, 0, 0, 0, 2, 0, reps[0], 2, 0, reps[1], 3, 0, 0, 0, 4, 0, 1,
        first, 0, 0, 0, first + 1, 0, 0, 0]
      const size = payload.length * 2
      return [0x15, 0, 0x15, size, 0x15, size, 0x2c, 0x15, 4, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0, ...payload]
    }
    const first = page([0, 0], 1)
    const bytes = Uint8Array.from([...first, ...page([1, 0], 3)])
    const reader = { view: new DataView(bytes.buffer), offset: 0 }
    /** @type {ColumnDecoder} */
    const decoder = { type: 'INT32', codec: 'UNCOMPRESSED', parsers: DEFAULT_PARSERS, pathInSchema,
      element: schema[256], schemaPath: getSchemaPath(schema, pathInSchema) }
    const result = readColumn(reader, { groupStart: 0, groupRows: 3, selectStart: 0, selectEnd: 3 }, decoder, chunk => {
      if (chunk.rowStart === 0) expect(reader.offset).toBe(first.length)
      expect([...chunk.columnData].flat(Infinity)).toEqual(chunk.rowStart === 0 ? [1] : [2, 3, 4])
    })
    expect(Array.from(result.definitionLevels ?? [])).toEqual([256, 256, 256, 256])
    expect(Array.from(result.repetitionLevels ?? [])).toEqual([0, 0, 256, 0])
  })
})

describe('readPage', () => {
  it('isolates an exposed dictionary from a custom decompressor Buffer', () => {
    /** @type {SchemaElement[]} */
    const schema = [
      { name: 'root', num_children: 1 },
      { name: 'value', type: 'INT32', repetition_type: 'REQUIRED' },
    ]
    const page = Buffer.alloc(24).subarray(8, 16)
    page.writeInt32LE(7, 0)
    page.writeInt32LE(9, 4)
    /** @type {ColumnDecoder} */
    const decoder = {
      pathInSchema: ['value'],
      type: 'INT32',
      element: schema[1],
      schemaPath: getSchemaPath(schema, ['value']),
      parsers: DEFAULT_PARSERS,
      codec: 'GZIP',
      compressors: { GZIP: () => page },
      preserveDictionary: true,
    }
    /** @type {PageHeader} */
    const header = {
      type: 'DICTIONARY_PAGE',
      compressed_page_size: 1,
      uncompressed_page_size: 8,
      dictionary_page_header: { encoding: 'PLAIN', num_values: 2 },
    }
    const reader = { view: new DataView(new ArrayBuffer(1)), offset: 0 }
    const { data } = readPage(reader, header, decoder, undefined, 0)
    expect(data).toEqual(Int32Array.of(7, 9))
    expect(data).toHaveProperty('buffer.byteLength', 8)
  })

  it('keeps dictionary indices greater than 255', () => {
    /** @type {SchemaElement[]} */
    const schema = [
      { name: 'root', num_children: 1 },
      { name: 'value', type: 'INT32', repetition_type: 'REQUIRED' },
    ]
    /** @type {ColumnDecoder} */
    const decoder = {
      pathInSchema: ['value'],
      type: 'INT32',
      element: schema[1],
      schemaPath: getSchemaPath(schema, ['value']),
      parsers: DEFAULT_PARSERS,
      codec: 'UNCOMPRESSED',
      preserveDictionary: true,
    }
    /** @type {PageHeader} */
    const header = {
      type: 'DATA_PAGE_V2',
      compressed_page_size: 4,
      uncompressed_page_size: 4,
      data_page_header_v2: {
        num_values: 2,
        num_nulls: 0,
        num_rows: 2,
        encoding: 'RLE_DICTIONARY',
        definition_levels_byte_length: 0,
        repetition_levels_byte_length: 0,
      },
    }
    // Nine-bit indices, followed by an RLE run of two copies of index 256.
    const reader = { view: new DataView(Uint8Array.of(9, 4, 0, 1).buffer), offset: 0 }
    const dictionary = new Int32Array(257)
    const { dictionaryPage } = readPage(reader, header, decoder, dictionary, 0)
    expect(dictionaryPage?.indices).toEqual(Uint16Array.of(256, 256))
  })

  it('skips a v2 page of a nested column by its row count', () => {
    /** @type {SchemaElement[]} */
    const schema = [
      { name: 'root', num_children: 1 },
      { name: 'list', repetition_type: 'OPTIONAL', converted_type: 'LIST', num_children: 1 },
      { name: 'list', repetition_type: 'REPEATED', num_children: 1 },
      { name: 'element', repetition_type: 'OPTIONAL', type: 'INT32' },
    ]
    const schemaPath = getSchemaPath(schema, ['list', 'list', 'element'])
    /** @type {ColumnDecoder} */
    const columnDecoder = {
      pathInSchema: ['list', 'list', 'element'],
      type: 'INT32',
      element: schema[3],
      schemaPath,
      parsers: DEFAULT_PARSERS,
      codec: 'UNCOMPRESSED',
    }
    /** @type {PageHeader} */
    const header = {
      type: 'DATA_PAGE_V2',
      uncompressed_page_size: 8,
      compressed_page_size: 8,
      data_page_header_v2: {
        num_values: 10,
        num_nulls: 0,
        num_rows: 5,
        encoding: 'PLAIN',
        definition_levels_byte_length: 0,
        repetition_levels_byte_length: 0,
      },
    }
    const reader = { view: new DataView(new ArrayBuffer(8)), offset: 0 }
    const result = readPage(reader, header, columnDecoder, undefined, 6)
    expect(result).toEqual({ skipped: 5 })
    expect(reader.offset).toBe(8)
  })
})

describe('parquetHeader', () => {
  it('walks the pages of a column chunk', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const arrayBuffer = await file.slice(0)
    const metadata = parquetMetadata(arrayBuffer)
    const meta = metadata.row_groups[0].columns[0].meta_data
    if (!meta) throw new Error('No column metadata')
    const { startByte, endByte } = getChunkPlan(meta)
    const reader = { view: new DataView(arrayBuffer, startByte, endByte - startByte), offset: 0 }

    const headers = []
    while (reader.offset < reader.view.byteLength) {
      const header = parquetHeader(reader)
      headers.push(header)
      reader.offset += header.compressed_page_size
    }

    expect(reader.offset).toBe(Number(meta.total_compressed_size))
    expect(headers.map(header => header.type)).toEqual(['DICTIONARY_PAGE', 'DATA_PAGE_V2'])
    expect(headers[0].dictionary_page_header).toEqual({ num_values: 1, encoding: 'PLAIN', is_sorted: undefined })
    expect(headers[1].data_page_header_v2).toMatchObject({
      num_values: 5,
      num_nulls: 1,
      num_rows: 5,
      encoding: 'RLE_DICTIONARY',
      definition_levels_byte_length: 2,
      repetition_levels_byte_length: 0,
      is_compressed: true,
      statistics: { null_count: 1n },
    })
  })
})

/**
 * @import {ByteRange, ColumnDecoder, ColumnMetaData, PageHeader, SchemaElement} from '../src/types.js'
 * @param {ColumnMetaData} meta
 * @returns {ByteRange}
 */
function getChunkPlan(meta) {
  const columnOffset = meta.dictionary_page_offset || meta.data_page_offset
  return {
    startByte: Number(columnOffset),
    endByte: Number(columnOffset + meta.total_compressed_size),
  }
}
