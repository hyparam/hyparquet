import { describe, expect, it } from 'vitest'
import { parquetMetadataAsync, parquetReadObjects } from '../src/index.js'
import { canSkipRowGroup } from '../src/filter.js'
import { asyncBufferFromFile } from '../src/node.js'

// Both files set FileMetaData.column_orders to an order other than
// TYPE_DEFINED_ORDER, and store min/max bounds that are not valid under the
// type order. parquet.thrift: a reader that does not know the column order
// must ignore min_value/max_value for that column.
describe('unknown column order', () => {
  it('parses column_orders', async () => {
    const file = await asyncBufferFromFile('test/files/unknown_column_order.parquet')
    const metadata = await parquetMetadataAsync(file)
    expect(metadata.column_orders).toEqual(['UNDEFINED'])
  })

  it('ignores row group statistics', async () => {
    // INT32 values 0..99 and a null, statistics min 1000 / max 2000
    const file = await asyncBufferFromFile('test/files/unknown_column_order.parquet')
    const rows = await parquetReadObjects({ file, filter: { c: { $lt: 50 } } })
    expect(rows.length).toBe(50)
  })

  it('ignores page index bounds', async () => {
    const file = await asyncBufferFromFile('test/files/unknown_column_order_page_index.parquet')
    const rows = await parquetReadObjects({ file, filter: { c: { $eq: 7 } }, usePageIndex: true })
    expect(rows).toEqual([{ c: 7 }])
  })

  it('uses statistics when the order is known', () => {
    /** @type {any} */
    const rowGroup = { columns: [{ meta_data: { statistics: { min_value: 1000, max_value: 2000 } } }] }
    const filter = { c: { $lt: 50 } }
    expect(canSkipRowGroup({ rowGroup, physicalColumns: ['c'], filter, columnOrders: ['TYPE_DEFINED_ORDER'] })).toBe(true)
    expect(canSkipRowGroup({ rowGroup, physicalColumns: ['c'], filter })).toBe(true)
    expect(canSkipRowGroup({ rowGroup, physicalColumns: ['c'], filter, columnOrders: ['UNDEFINED'] })).toBe(false)
  })
})
