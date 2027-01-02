import { describe, expect, it } from 'vitest'
import { parquetQuery } from '../src/query.js'
import { asyncBufferFromFile } from '../src/node.js'
import { parquetMetadataAsync } from '../src/metadata.js'
import { parquetReadColumn, parquetReadObjects } from '../src/read.js'
import { rowIndex } from '../src/index.js'
import { countingBuffer } from './helpers.js'

describe('parquetQuery', () => {
  it('throws error for undefined file', async () => {
    // @ts-expect-error testing invalid input
    await expect(parquetQuery({ file: undefined }))
      .rejects.toThrow('parquet expected AsyncBuffer')
  })

  it('reads data without orderBy', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
      { a: 'abc', b: 2, c: 3, d: true, e: null },
      { a: 'abc', b: 3, c: 4, d: true, e: null },
      { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
      { a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
    ])
  })

  it('reads data with orderBy', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, orderBy: 'c' })
    expect(rows).toEqual([
      { __index__: 0, a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
      { __index__: 4, a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
      { __index__: 1, a: 'abc', b: 2, c: 3, d: true, e: null },
      { __index__: 2, a: 'abc', b: 3, c: 4, d: true, e: null },
      { __index__: 3, a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
    ])
  })

  it('reads data with orderBy and limits', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, orderBy: 'c', rowStart: 1, rowEnd: 4 })
    expect(rows).toEqual([
      { __index__: 4, a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
      { __index__: 1, a: 'abc', b: 2, c: 3, d: true, e: null },
      { __index__: 2, a: 'abc', b: 3, c: 4, d: true, e: null },
    ])
  })

  it('preserves physical row indices when sorting with limits and projection', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const options = { file, orderBy: 'c', rowStart: 1, rowEnd: 4, columns: ['b'] }
    const rows = await parquetQuery({ ...options, includeRowIndex: true })
    expect(rows.map(row => row[rowIndex])).toEqual([4, 1, 2])
    expect(rows.map(row => row.b)).toEqual([5, 2, 3])
    for (const row of rows) {
      expect(Object.getOwnPropertyDescriptor(row, rowIndex)).toEqual({
        value: row.__index__, enumerable: false, writable: false, configurable: false,
      })
      expect(Object.keys(row)).toEqual(['__index__', 'b'])
    }
    const withoutIndices = await parquetQuery(options)
    expect(withoutIndices.every(row => !Object.hasOwn(row, rowIndex))).toBe(true)
    expect(JSON.stringify(rows)).toBe(JSON.stringify(withoutIndices))
  })

  it('sorts nulls after all other values', async () => {
    const file = await asyncBufferFromFile('test/files/delta_encoding_optional_column.parquet')
    const names = await parquetReadColumn({ file, columns: ['c_first_name'] })
    const nonNull = Array.from(names).filter(name => name !== null)
    expect(nonNull).toHaveLength(97)
    const expected = [...nonNull.sort(), null, null, null]

    const rows = await parquetQuery({ file, orderBy: 'c_first_name' })
    expect(rows.map(row => row.c_first_name)).toEqual(expected)

    const limited = await parquetQuery({ file, orderBy: 'c_first_name', rowStart: 60, rowEnd: 70 })
    expect(limited.map(row => row.c_first_name)).toEqual(expected.slice(60, 70))

    const filter = { c_customer_sk: { $gt: 0 } }
    const filtered = await parquetQuery({ file, filter, orderBy: 'c_first_name' })
    expect(filtered.map(row => row.c_first_name)).toEqual(expected)
  })

  it('sorts NaN after numbers and before nulls', async () => {
    const file = await asyncBufferFromFile('test/files/float16_nonzeros_and_nans.parquet')
    const rows = await parquetQuery({ file, orderBy: 'x' })
    expect(rows.map(row => row.x)).toEqual([-2, -1, 0, -0, 1, 2, NaN, null])
  })

  it('skips unselected row groups when sorting', async () => {
    const file = countingBuffer(await asyncBufferFromFile('test/files/alpha.parquet'))
    const metadata = await parquetMetadataAsync(file)
    const firstGroupEnd = Number(metadata.row_groups[0].num_rows)

    file.bytes = 0
    const ids = await parquetReadColumn({ file, metadata, columns: ['id'] })
    const sortBytes = file.bytes
    const rowStart = Array.from(ids, (value, index) => ({ value, index }))
      .sort((a, b) => a.value < b.value ? -1 : a.value > b.value ? 1 : 0)
      .findIndex(row => row.index < firstGroupEnd)

    file.bytes = 0
    await parquetReadObjects({ file, metadata, columns: ['id'], rowStart: 0, rowEnd: firstGroupEnd })
    const groupBytes = file.bytes

    file.bytes = 0
    const rows = await parquetQuery({
      file, metadata, columns: ['id'], orderBy: 'id', rowStart, rowEnd: rowStart + 1,
    })
    expect(rows).toHaveLength(1)
    expect(rows[0].__index__).toBeLessThan(firstGroupEnd)
    expect(file.bytes).toBe(sortBytes + groupBytes)
  })

  it('reads data with rowStart and rowEnd without orderBy', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, rowStart: 1, rowEnd: 4 })
    expect(rows).toEqual([
      { a: 'abc', b: 2, c: 3, d: true, e: null },
      { a: 'abc', b: 3, c: 4, d: true, e: null },
      { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
    ])
  })

  it('reads data with filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { c: { $eq: 2 } } })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [ 1, 2, 3 ] },
      { a: 'abc', b: 5, c: 2, d: true, e: [ 1, 2 ] },
    ])
  })

  it('reads data with filter and rowStart/rowEnd', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { c: { $eq: 2 } }, rowStart: 1, rowEnd: 5 })
    expect(rows).toEqual([ { a: 'abc', b: 5, c: 2, d: true, e: [ 1, 2 ] } ])
  })

  it('paginates filtered results from a large row group', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const metadata = await parquetMetadataAsync(file)
    // An empty projection lets us exercise row assembly without decoding columns.
    metadata.num_rows = 200000n
    metadata.row_groups[0].num_rows = metadata.num_rows
    const rows = await parquetQuery({
      file, metadata, columns: [], filter: {}, rowStart: 1, rowEnd: 3, includeRowIndex: true,
    })
    expect(rows.map(row => row[rowIndex])).toEqual([1, 2])
  })

  it('reads data with filter and orderBy', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { c: { $eq: 2 } }, orderBy: 'b' })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [ 1, 2, 3 ] },
      { a: 'abc', b: 5, c: 2, d: true, e: [ 1, 2 ] },
    ])
  })

  it('reads data with filter, orderBy, and rowStart/rowEnd', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { c: { $eq: 2 } }, orderBy: 'b', rowStart: 1, rowEnd: 2 })
    expect(rows).toEqual([ { a: 'abc', b: 5, c: 2, d: true, e: [ 1, 2 ] } ])
  })

  it('reads data with multiple column filter operators', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { c: { $gt: 1, $lt: 4 }, d: { $eq: true } } })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
      { a: 'abc', b: 2, c: 3, d: true, e: null },
      { a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
    ])
  })

  it('reads data with $and filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { $and: [{ c: { $eq: 2 } }, { e: { $eq: [1, 2, 3] } }] } })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
    ])
  })

  it('reads data with $or filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { $or: [{ c: { $eq: 2 } }, { d: { $eq: false } }] } })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
      { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
      { a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
    ])
  })

  it('reads data with $nor filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { $nor: [{ c: { $eq: 2 } }, { d: { $eq: true } }] } })
    expect(rows).toEqual([
      { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
    ])
  })

  it('reads data with $not filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { c: { $not: { $eq: 2 } } } })
    expect(rows).toEqual([
      { a: 'abc', b: 2, c: 3, d: true, e: null },
      { a: 'abc', b: 3, c: 4, d: true, e: null },
      { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
    ])
  })

  it('reads data with $gt filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { b: { $gt: 3 } } })
    expect(rows).toEqual([
      { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
      { a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
    ])
  })


  it('reads data with $gte filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { b: { $gte: 3 } } })
    expect(rows).toEqual([
      { a: 'abc', b: 3, c: 4, d: true, e: null },
      { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
      { a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
    ])
  })

  it('reads data with $lt filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { b: { $lt: 3 } } })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
      { a: 'abc', b: 2, c: 3, d: true, e: null },
    ])
  })

  it('reads data with $lte filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { b: { $lte: 3 } } })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
      { a: 'abc', b: 2, c: 3, d: true, e: null },
      { a: 'abc', b: 3, c: 4, d: true, e: null },
    ])
  })

  it('reads data with $ne filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { b: { $ne: 3 } } })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
      { a: 'abc', b: 2, c: 3, d: true, e: null },
      { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
      { a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
    ])
  })

  it('reads data with $in filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { b: { $in: [2, 4] } } })
    expect(rows).toEqual([
      { a: 'abc', b: 2, c: 3, d: true, e: null },
      { a: null, b: 4, c: 5, d: false, e: [1, 2, 3] },
    ])
  })

  it('reads data with $nin filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, filter: { b: { $nin: [2, 4] } } })
    expect(rows).toEqual([
      { a: 'abc', b: 1, c: 2, d: true, e: [1, 2, 3] },
      { a: 'abc', b: 3, c: 4, d: true, e: null },
      { a: 'abc', b: 5, c: 2, d: true, e: [1, 2] },
    ])
  })

  it('reads data efficiently with filter', async () => {
    const originalFile = await asyncBufferFromFile('test/files/alpha.parquet')
    // don't count metadata reads
    const metadata = await parquetMetadataAsync(originalFile)
    const file = countingBuffer(await asyncBufferFromFile('test/files/alpha.parquet'))
    // Query for rows where id = 'kk'
    const rows = await parquetQuery({ file, metadata, filter: { id: { $eq: 'kk' } } })
    expect(rows).toEqual([{ id: 'kk' }])
    // if we weren't skipping row groups, this would be higher
    expect(file.fetches).toBe(1) // 1 row group
    expect(file.bytes).toBe(437) // 3rd row group
  })

  it('reads data efficiently with filter and sort', async () => {
    const originalFile = await asyncBufferFromFile('test/files/alpha.parquet')
    // don't count metadata reads
    const metadata = await parquetMetadataAsync(originalFile)
    const file = countingBuffer(await asyncBufferFromFile('test/files/alpha.parquet'))
    const rows = await parquetQuery({ file, metadata, filter: { id: { $gt: 'xx' } }, orderBy: 'id' } )
    expect(rows[0]).toEqual({ id: 'xy' })
    expect(file.fetches).toBe(1) // 1 row group
    expect(file.bytes).toBe(335)
  })

  it('filter on columns that are not selected', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    const rows = await parquetQuery({ file, columns: ['a', 'b'], filter: { c: { $eq: 2 } } })
    expect(rows).toEqual([
      { a: 'abc', b: 1 },
      { a: 'abc', b: 5 },
    ])
  })

  it('filters on nested struct fields with dot-notation', async () => {
    const file = await asyncBufferFromFile('test/files/hyparquet_struct.parquet')
    const rows = await parquetQuery({ file, filter: { 'person.name': { $eq: 'Ada' } } })
    expect(rows).toEqual([{ person: { name: 'Ada', address: { city: 'London' } } }])
  })

  it('filters on deeply nested struct fields', async () => {
    const file = await asyncBufferFromFile('test/files/hyparquet_struct.parquet')
    const rows = await parquetQuery({ file, filter: { 'person.address.city': { $eq: 'London' } } })
    expect(rows).toEqual([{ person: { name: 'Ada', address: { city: 'London' } } }])
  })

  it('filters on nested struct fields with operators', async () => {
    const file = await asyncBufferFromFile('test/files/hyparquet_struct.parquet')
    const rows = await parquetQuery({ file, filter: { 'person.name': { $gte: 'B' } } })
    expect(rows).toEqual([
      { person: { name: 'Ben', address: null } },
      { person: { name: 'Cara', address: { city: null } } },
    ])
  })

  it('matches null on a nested path when a parent struct is null', async () => {
    const file = await asyncBufferFromFile('test/files/hyparquet_struct.parquet')
    const nullCity = await parquetQuery({ file, filter: { 'person.address.city': { $eq: null } } })
    expect(nullCity).toEqual([
      { person: null },
      { person: { name: 'Ben', address: null } },
      { person: { name: 'Cara', address: { city: null } } },
    ])
    const city = await parquetQuery({ file, filter: { 'person.address.city': { $ne: null } } })
    expect(city).toEqual([{ person: { name: 'Ada', address: { city: 'London' } } }])
  })

  it('throws on non-existent column in filter', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    await expect(parquetQuery({ file, filter: { nonExistent: { $eq: 1 } } }))
      .rejects.toThrow('parquet filter columns not found: nonExistent')
  })

  it('throws on non-existent column in orderBy', async () => {
    const file = await asyncBufferFromFile('test/files/datapage_v2.snappy.parquet')
    await expect(parquetQuery({ file, orderBy: 'nonExistent' }))
      .rejects.toThrow('parquet orderBy column not found: nonExistent')
  })
})
