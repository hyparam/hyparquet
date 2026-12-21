import { describe, expect, it, vi } from 'vitest'
import { parquetMetadataAsync, parquetRead, parquetReadObjects, rowIndex } from '../src/index.js'
import { asyncBufferFromFile } from '../src/node.js'
import { countingBuffer, decimalString } from './helpers.js'

/** @import {ColumnData} from '../src/types.js' */

vi.mock('../src/convert.js', { spy: true })

/**
 * @param {() => Promise<void>} callback
 */
async function expectNoUnhandledRejections(callback) {
  /** @type {unknown[]} */
  const unhandled = []
  /** @param {unknown} reason */
  function onUnhandled(reason) {
    unhandled.push(reason)
  }
  process.on('unhandledRejection', onUnhandled)
  try {
    await callback()
    await new Promise(resolve => setTimeout(resolve, 50))
    expect(unhandled).toEqual([])
  } finally {
    process.off('unhandledRejection', onUnhandled)
  }
}

/**
 * page_index.parquet where the first page read rejects and the second throws synchronously.
 *
 * @returns {Promise<{ metadata: import('../src/types.js').FileMetaData, file: import('../src/types.js').AsyncBuffer }>}
 */
async function pageFailingFile() {
  const file = await asyncBufferFromFile('test/files/page_index.parquet')
  const metadata = await parquetMetadataAsync(file)
  const offsetIndexStarts = new Set(metadata.row_groups.flatMap(rowGroup =>
    rowGroup.columns.map(column => Number(column.offset_index_offset))
  ))
  let pageReads = 0
  return {
    metadata,
    file: {
      byteLength: file.byteLength,
      /**
       * @param {number} start
       * @param {number} [end]
       * @returns {Promise<ArrayBuffer> | ArrayBuffer}
       */
      slice(start, end) {
        if (!offsetIndexStarts.has(start)) {
          pageReads++
          if (pageReads === 1) return Promise.reject(new Error('simulated async page failure'))
          if (pageReads === 2) throw new Error('simulated sync page failure')
        }
        return file.slice(start, end)
      },
    },
  }
}

/**
 * @returns {Promise<{ metadata: import('../src/types.js').FileMetaData, file: import('../src/types.js').AsyncBuffer }>}
 */
async function rowGroupFailingFile() {
  const file = await asyncBufferFromFile('test/files/rowgroups.parquet')
  const metadata = await parquetMetadataAsync(file)
  const failedColumn = metadata.row_groups[1].columns[0].meta_data
  if (!failedColumn) throw new Error('expected column metadata')
  const failedStart = Number(failedColumn.dictionary_page_offset || failedColumn.data_page_offset)
  const failedEnd = failedStart + Number(failedColumn.total_compressed_size)
  return {
    metadata,
    file: {
      byteLength: file.byteLength,
      /**
       * @param {number} start
       * @param {number} [end]
       * @returns {Promise<ArrayBuffer> | ArrayBuffer}
       */
      slice(start, end) {
        if (start === failedStart && end === failedEnd) {
          return Promise.reject(new Error('simulated read failure'))
        }
        return file.slice(start, end)
      },
    },
  }
}

describe('rowIndex', () => {
  it('is opt-in and omitted by enumeration, serialization, and copying', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const plain = await parquetReadObjects({ file, rowEnd: 1 })
    expect(Object.getOwnPropertySymbols(plain[0])).toEqual([])
    const [row] = await parquetReadObjects({ file, rowEnd: 1, includeRowIndex: true })
    expect(row[rowIndex]).toBe(0)
    expect(Object.getOwnPropertyDescriptor(row, rowIndex)).toEqual({
      value: 0, enumerable: false, writable: false, configurable: false,
    })
    expect(Object.keys(row)).toEqual(Object.keys(plain[0]))
    expect(JSON.stringify(row)).toBe(JSON.stringify(plain[0]))
    expect(Reflect.ownKeys({ ...row })).toEqual(Object.keys(plain[0]))
    expect(Reflect.ownKeys(Object.assign({}, row))).toEqual(Object.keys(plain[0]))
  })

  it('preserves positions across row groups and requested ranges', async () => {
    const file = await asyncBufferFromFile('test/files/rowgroups.parquet')
    const rows = await parquetReadObjects({ file, rowStart: 2, rowEnd: 13, includeRowIndex: true })
    expect(rows.map(row => row[rowIndex])).toEqual(Array.from({ length: 11 }, (_, i) => i + 2))
  })

  it('preserves positions through filtering and projection in onComplete', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    await parquetRead({
      file, rowFormat: 'object', includeRowIndex: true,
      columns: ['a'], rowStart: 1, filter: { b: { $in: [3, 5] } },
      onComplete(rows) {
        expect(rows.map(row => row[rowIndex])).toEqual([2, 4])
        expect(rows).toEqual([{ a: 'abc' }, { a: 'abc' }])
      },
    })
  })

  it('rejects array output', async () => {
    const file = await asyncBufferFromFile('test/files/rowgroups.parquet')
    await expect(parquetRead({ file, includeRowIndex: true }))
      .rejects.toThrow('parquet includeRowIndex requires rowFormat: "object"')
  })
})

describe('parquetRead', () => {
  it('throws error for undefined file', async () => {
    // @ts-expect-error testing invalid input
    await expect(parquetRead({ file: undefined }))
      .rejects.toThrow('parquet expected AsyncBuffer')
  })

  it('throws error for undefined byteLength', async () => {
    const file = { byteLength: undefined, slice: () => new ArrayBuffer(0) }
    // @ts-expect-error testing invalid input
    await expect(parquetRead({ file }))
      .rejects.toThrow('parquet expected AsyncBuffer')
  })

  it('read row range', async () => {
    const file = await asyncBufferFromFile('test/files/rowgroups.parquet')
    await parquetRead({
      file,
      rowStart: 2,
      rowEnd: 4,
      onComplete(rows) {
        expect(rows).toEqual([[3n], [4n]])
      },
    })
  })

  it('row range overestimate', async () => {
    const file = await asyncBufferFromFile('test/files/rowgroups.parquet')
    await parquetRead({
      file,
      rowEnd: 100,
      onComplete(rows) {
        expect(rows).toEqual([
          [1n], [2n], [3n], [4n], [5n], [6n], [7n], [8n], [9n], [10n], [11n], [12n], [13n], [14n], [15n],
        ])
      },
    })
  })

  it('read a single column as typed array', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    await parquetRead({
      file,
      columns: ['b'],
      onChunk(chunk) {
        expect(chunk).toEqual({
          columnName: 'b',
          columnData: new Int32Array([1, 2, 3, 4, 5]),
          rowStart: 0,
          rowEnd: 5,
        })
        expect(chunk.columnData).toBeInstanceOf(Int32Array)
      },
    })
  })

  it('read a list-like column', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    await parquetRead({
      file,
      columns: ['e'],
      onChunk(chunk) {
        expect(chunk).toEqual({
          columnName: 'e',
          columnData: [[1, 2, 3], null, null, [1, 2, 3], [1, 2]],
          rowStart: 0,
          rowEnd: 5,
        })
      },
      onComplete(rows) {
        expect(rows).toEqual([
          [[1, 2, 3]],
          [null],
          [null],
          [[1, 2, 3]],
          [[1, 2]],
        ])
      },
    })
  })

  it('read a map-like column', async () => {
    const file = await asyncBufferFromFile('test/files/nullable.impala.parquet')
    await parquetRead({
      file,
      columns: ['int_map'],
      onChunk(chunk) {
        expect(chunk).toEqual({
          columnName: 'int_map',
          columnData: [
            { k1: 1, k2: 100 },
            { k1: 2, k2: null },
            { },
            { },
            { },
            null,
            { k1: null, k3: null },
          ],
          rowStart: 0,
          rowEnd: 7,
        })
      },
      onComplete(rows) {
        expect(rows).toEqual([
          [{ k1: 1, k2: 100 }],
          [{ k1: 2, k2: null }],
          [{ }],
          [{ }],
          [{ }],
          [null],
          [{ k1: null, k3: null }],
        ])
      },
    })
  })

  it('format row as object', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    await parquetRead({
      file,
      columns: ['c'],
      rowFormat: 'object',
      onComplete(rows) {
        expect(rows).toEqual([
          { c: 2 },
          { c: 3 },
          { c: 4 },
          { c: 5 },
          { c: 2 },
        ])
      },
    })
  })

  it('read columns out of order', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    await parquetRead({
      file,
      columns: ['c', 'b', 'c'],
      onComplete(rows) {
        expect(rows).toEqual([
          [2, 1, 2],
          [3, 2, 3],
          [4, 3, 4],
          [5, 4, 5],
          [2, 5, 2],
        ])
      },
    })
  })

  it('throws error if requested column is not found', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    await expect(parquetRead({
      file,
      columns: ['a', 'missing'],
      onComplete: () => {},
    })).rejects.toThrow('parquet column not found: missing')
  })

  it('read objects and return a promise', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetReadObjects({ file })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
      { a: 'abc', b: 2, c: 3, d: true, e: null },
      { a: 'abc', b: 3, c: 4, d: true, e: null },
      { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
      { a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
    ])
  })

  it('does not use OffsetIndex by default', async () => {
    const file = await asyncBufferFromFile('test/files/offset_indexed.parquet')
    const metadata = await parquetMetadataAsync(file)
    const counting = countingBuffer(file)
    const rows = await parquetReadObjects({
      file: counting,
      metadata,
      rowStart: 97,
      rowEnd: 98,
      columns: ['content'],
    })
    // expect(rows[0].id).toBe(98n)
    expect(rows[0].content).toMatch(/^brown data sit fox/)
    expect(counting.fetches).toBe(1) // 1 column chunk
    expect(counting.bytes).toBe(14334)
  })

  it('uses OffsetIndex with dictionary-encoded columns', async () => {
    const file = await asyncBufferFromFile('test/files/dictionary_offset_indexed.parquet')
    const allRows = await parquetReadObjects({ file })

    const subset = await parquetReadObjects({
      file,
      rowStart: 50,
      rowEnd: 100,
      useOffsetIndex: true,
    })

    expect(subset).toHaveLength(50)
    for (let i = 0; i < subset.length; i++) {
      expect(subset[i]).toEqual(allRows[50 + i])
    }
  })

  it('uses OffsetIndex across multiple pages without repeating earlier rows', async () => {
    const file = await asyncBufferFromFile('test/files/dictionary_offset_indexed.parquet')
    const allRows = await parquetReadObjects({ file, useOffsetIndex: false })

    expect(allRows).toHaveLength(200)

    const firstWindow = await parquetReadObjects({
      file,
      rowStart: 0,
      rowEnd: 100,
      useOffsetIndex: true,
    })
    const secondWindow = await parquetReadObjects({
      file,
      rowStart: 100,
      rowEnd: 200,
      useOffsetIndex: true,
    })

    expect(firstWindow).toEqual(allRows.slice(0, 100))
    expect(secondWindow).toEqual(allRows.slice(100, 200))
  })

  it('fetches a dictionary separately when skipping leading data pages', async () => {
    const file = await asyncBufferFromFile('test/files/page_index.parquet')
    const metadata = await parquetMetadataAsync(file)
    const counting = countingBuffer(file)

    const rows = await parquetReadObjects({
      file: counting,
      metadata,
      columns: ['category'],
      rowStart: 1200,
      rowEnd: 1210,
      useOffsetIndex: true,
    })

    expect(rows).toHaveLength(10)
    expect(rows[0].category).toBe('cat-0')
    expect(counting.bytes).toBeLessThan(500)
  })

  it('uses OffsetIndex to skip pages', async () => {
    const file = await asyncBufferFromFile('test/files/offset_indexed.parquet')
    const metadata = await parquetMetadataAsync(file)
    const counting = countingBuffer(file)
    const rows = await parquetReadObjects({
      file: counting,
      metadata,
      rowStart: 97,
      rowEnd: 98,
      columns: ['content'],
      useOffsetIndex: true,
    })
    // much less data, one extra fetch for the offset index
    expect(rows[0].content).toMatch(/^brown data sit fox/)
    expect(counting.fetches).toBe(2) // 1 offset index + 1 page
    expect(counting.bytes).toBe(892)
  })

  it('uses OffsetIndex when dictionary_page_offset is missing (polars)', async () => {
    // polars writes RLE_DICTIONARY columns without setting dictionary_page_offset
    const file = await asyncBufferFromFile('test/files/offset_index_no_dict_offset.parquet')
    const allRows = await parquetReadObjects({ file })
    const rows = await parquetReadObjects({ file, rowEnd: 1, useOffsetIndex: true })
    expect(rows).toEqual(allRows.slice(0, 1))
  })

  it('uses OffsetIndex with struct sub-columns having different page counts', async () => {
    // struct sub-columns may have different page boundaries with offset index
    const file = await asyncBufferFromFile('test/files/struct_offset_index.parquet')
    const allRows = await parquetReadObjects({ file })
    const firstRows = await parquetReadObjects({ file, rowEnd: 3, useOffsetIndex: true })
    const laterRows = await parquetReadObjects({ file, rowStart: 15, rowEnd: 18, useOffsetIndex: true })
    expect(firstRows).toEqual(allRows.slice(0, 3))
    expect(laterRows).toEqual(allRows.slice(15, 18))
  })

  it('skips v2 pages of nested columns by rows', async () => {
    const file = await asyncBufferFromFile('test/files/nested_v2_pages.parquet')
    const allRows = await parquetReadObjects({ file })
    for (let rowStart = 0; rowStart < allRows.length; rowStart++) {
      const rows = await parquetReadObjects({ file, rowStart, rowEnd: rowStart + 3 })
      expect(rows).toEqual(allRows.slice(rowStart, rowStart + 3))
    }
  })

  it('reports row positions of nested v2 chunks after skipped pages', async () => {
    const file = await asyncBufferFromFile('test/files/nested_v2_pages.parquet')
    const allRows = await parquetReadObjects({ file })
    /** @type {ColumnData[]} */
    const chunks = []
    await parquetRead({
      file,
      columns: ['list'],
      rowStart: 30,
      onChunk(chunk) {
        chunks.push(chunk)
      },
    })
    expect(chunks.length).toBeGreaterThan(0)
    for (const { columnData, rowStart, rowEnd } of chunks) {
      expect(Array.from(columnData)).toEqual(allRows.slice(rowStart, rowEnd).map(row => row.list))
    }
  })

  it('reads only required row groups on the boundary', async () => {
    const originalFile = await asyncBufferFromFile('test/files/alpha.parquet')
    const metadata = await parquetMetadataAsync(originalFile)
    const file = countingBuffer(originalFile)
    await parquetReadObjects({
      file,
      metadata,
      rowStart: 100,
      rowEnd: 200,
    })
    expect(file.fetches).toBe(1) // 1 rowgroup
    expect(file.bytes).toBe(441) // bytes for 2nd rowgroup
  })

  it('groups column chunks', async () => {
    const file = await asyncBufferFromFile('test/files/offset_indexed.parquet')
    const metadata = await parquetMetadataAsync(file)
    const counting = countingBuffer(file)

    // check onPage callback
    const [row] = await parquetReadObjects({
      file: counting,
      metadata,
      rowStart: 25,
      rowEnd: 26,
    })
    expect(row).toEqual({ id: 26n, content: expect.any(String) })
    expect(counting.fetches).toBe(1) // 1 column chunk run
    expect(counting.bytes).toBe(14768)
  })

  it('groups adjacent column chunks when columns are specified', async () => {
    const file = await asyncBufferFromFile('test/files/offset_indexed.parquet')
    const metadata = await parquetMetadataAsync(file)
    const counting = countingBuffer(file)

    // check onPage callback
    const [row] = await parquetReadObjects({
      file: counting,
      metadata,
      rowStart: 25,
      rowEnd: 26,
      columns: ['id', 'content'],
    })
    expect(row).toEqual({ id: 26n, content: expect.any(String) })
    expect(counting.fetches).toBe(1) // 2 adjacent column chunks in 1 run
    expect(counting.bytes).toBe(14768)
  })

  it('reads individual pages', async () => {
    const file = await asyncBufferFromFile('test/files/offset_indexed.parquet')
    const metadata = await parquetMetadataAsync(file)
    const counting = countingBuffer(file)
    /** @type {import('../src/types.js').SubColumnData[]} */
    const pages = []

    // check onPage callback
    await parquetRead({
      file: counting,
      metadata,
      rowStart: 25,
      rowEnd: 50,
      columns: ['content'],
      onPage(page) {
        pages.push(page)
      },
    })

    expect(pages.length).toBe(2) // 2 pages read
    expect(counting.fetches).toBe(1) // 1 column chunk
    expect(counting.bytes).toBe(14334)
  })

  it('assembles lists but not structs in page callbacks', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2_nested_nulls.parquet')
    /** @type {import('../src/types.js').SubColumnData[]} */
    const pages = []
    await parquetRead({ file, rowEnd: 4, onPage: page => pages.push(page) })
    expect(pages.map(page => ({ ...page, columnData: page.columnData.slice(0, 4) }))).toEqual([
      {
        pathInSchema: ['items', 'list', 'element', 'id'],
        columnData: [[], [1], null, [3, 3, 3]],
        rowStart: 0,
        rowEnd: 20,
      },
      {
        pathInSchema: ['items', 'list', 'element', 'name'],
        columnData: [[], ['n1'], null, ['n0', null, null]],
        rowStart: 0,
        rowEnd: 20,
      },
    ])
  })

  it('keeps default parsers for types a custom parser does not override', async () => {
    const file = await asyncBufferFromFile('test/files/duckdb4442.parquet')
    const rows = await parquetReadObjects({
      file,
      parsers: { stringFromBytes: () => 'custom' },
    })
    expect(rows[0].call_type).toBe('custom')
    expect(rows[0].call_date).toEqual(new Date('2011-10-06T22:21:49.580Z'))
  })

  it('filter rows with parquetRead', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    await parquetRead({
      file,
      rowFormat: 'object',
      filter: { b: { $gt: 2 } },
      onComplete(rows) {
        expect(rows).toEqual([
          { a: 'abc', b: 3, c: 4, d: true, e: null },
          { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
          { a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
        ])
      },
    })
  })

  it('filter rows with parquetReadObjects', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetReadObjects({
      file,
      filter: { b: { $lte: 2 } },
    })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
      { a: 'abc', b: 2, c: 3, d: true, e: null },
    ])
  })

  it('filter with column projection', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    // Select columns a and d, but filter on b
    const rows = await parquetReadObjects({
      file,
      columns: ['a', 'd'],
      filter: { b: { $eq: 3 } },
    })
    // Result should only have a and d columns, not b
    expect(rows).toEqual([
      { a: 'abc', d: true },
    ])
  })

  it('skipped pages should not emit chunks with undefined data', async () => {
    const file = await asyncBufferFromFile('test/files/offset_indexed.parquet')
    /** @type {{ columnName: string, columnData: any, rowStart: number, rowEnd: number }[]} */
    const chunks = []
    await parquetRead({
      file,
      columns: ['content'],
      rowStart: 50,
      rowEnd: 100,
      onChunk(chunk) {
        chunks.push(chunk)
      },
    })

    // Every emitted chunk should contain only real string values, not undefined
    for (const chunk of chunks) {
      for (let i = 0; i < chunk.columnData.length; i++) {
        expect(typeof chunk.columnData[i]).toBe('string')
      }
    }

    // No chunk should start before the selection range's first relevant page
    // The first page that overlaps with row 50 starts at row 37
    for (const chunk of chunks) {
      expect(chunk.rowStart).toBeGreaterThanOrEqual(37)
    }
  })

  it('does not skip row groups on legacy statistics of FIXED_LEN_BYTE_ARRAY decimals', async () => {
    // written by parquet-mr 1.8.2 with deprecated min 2 and max 24, but the column holds 1
    const file = await asyncBufferFromFile('test/files/fixed_length_decimal.parquet')
    const rows = await parquetReadObjects({ file, filter: { value: { $eq: 1 } } })
    expect(rows).toEqual([{ value: 1 }])
  })

  it('reads DECIMAL columns through decimalFromUnscaled', async () => {
    const parsers = { decimalFromUnscaled: decimalString }
    const file = await asyncBufferFromFile('test/files/issue115decimal.parquet')
    expect(await parquetReadObjects({ file, parsers })).toEqual([{ amount: '-12345.67' }])
    const bytes = await asyncBufferFromFile('test/files/byte_array_decimal.parquet')
    const rows = await parquetReadObjects({ file: bytes, parsers, rowEnd: 2 })
    expect(rows).toEqual([{ value: '1.00' }, { value: '2.00' }])
  })

  it('requires compressors for compressed files', async () => {
    const file = await asyncBufferFromFile('test/files/rle_boolean_encoding.parquet')
    await expect(parquetReadObjects({ file }))
      .rejects.toThrow('parquet unsupported compression codec: GZIP')
  })

  it('does not leak unhandled rejections when a row group read fails', async () => {
    const { file, metadata } = await rowGroupFailingFile()

    await expectNoUnhandledRejections(async () => {
      await expect(parquetReadObjects({ file, metadata }))
        .rejects.toThrow('simulated read failure')
    })
  })

  it('does not leak unhandled rejections from onChunk when a read fails', async () => {
    const { file, metadata } = await rowGroupFailingFile()

    await expectNoUnhandledRejections(async () => {
      await expect(parquetRead({ file, metadata, onChunk: vi.fn() }))
        .rejects.toThrow('simulated read failure')
    })
  })

  it('rejects a missing schema path before starting any reads', async () => {
    const file = await asyncBufferFromFile('test/files/rowgroups.parquet')
    const metadata = await parquetMetadataAsync(file)
    // last column chunk of the last row group names a column not in the schema
    const lastColumn = metadata.row_groups.at(-1)?.columns.at(-1)?.meta_data
    if (!lastColumn) throw new Error('expected column metadata')
    lastColumn.path_in_schema = ['missing']
    const slice = vi.fn(() => Promise.reject(new Error('simulated read failure')))

    await expectNoUnhandledRejections(async () => {
      await expect(parquetRead({ file: { byteLength: file.byteLength, slice }, metadata }))
        .rejects.toThrow('parquet schema element not found: missing')
    })
    expect(slice).not.toHaveBeenCalled()
  })

  it('reads the selected pages of all offset-indexed columns together', async () => {
    const file = await asyncBufferFromFile('test/files/dictionary_offset_indexed.parquet')
    const metadata = await parquetMetadataAsync(file)
    const counting = countingBuffer(file)
    const rows = await parquetReadObjects({ file: counting, metadata, rowStart: 0, rowEnd: 1, useOffsetIndex: true })
    const allRows = await parquetReadObjects({ file, metadata })
    expect(rows).toEqual(allRows.slice(0, 1))
    expect(counting.fetches).toBe(2) // 1 for both offset indexes, 1 for both columns' pages
    expect(counting.bytes).toBe(1306)
  })

  it('reads skipped-page selections of plain and dictionary columns together', async () => {
    const file = await asyncBufferFromFile('test/files/page_index.parquet')
    const metadata = await parquetMetadataAsync(file)
    const counting = countingBuffer(file)
    const rows = await parquetReadObjects({ file: counting, metadata, rowStart: 1200, rowEnd: 1210, useOffsetIndex: true })
    const allRows = await parquetReadObjects({ file, metadata })
    expect(rows).toEqual(allRows.slice(1200, 1210))
    // 1 for all offset indexes, 1 per column's selected pages, 1 for the category dictionary
    expect(counting.fetches).toBe(6)
    expect(counting.bytes).toBe(3085)
  })

  it('does not leak unhandled rejections when a page read throws synchronously', async () => {
    const { file, metadata } = await pageFailingFile()

    await expectNoUnhandledRejections(async () => {
      await expect(parquetReadObjects({ file, metadata, rowStart: 1200, rowEnd: 1210, useOffsetIndex: true }))
        .rejects.toThrow('simulated async page failure')
    })
  })

  it('does not leak unhandled rejections from onChunk when a page read throws synchronously', async () => {
    const { file, metadata } = await pageFailingFile()

    await expectNoUnhandledRejections(async () => {
      await expect(parquetRead({ file, metadata, rowStart: 1200, rowEnd: 1210, useOffsetIndex: true, onChunk: vi.fn() }))
        .rejects.toThrow('simulated async page failure')
    })
  })
})
