/**
 * @import {AsyncColumn, AsyncPages, AsyncRowGroup, ByteRange, ChunkPlan, ColumnDecoder, DecodedArray, GroupPlan, PageLocation, ParquetParsers, ParquetReadOptions, SchemaTree} from '../src/types.js'
 */

import { assembleColumn } from './assemble.js'
import { readColumn } from './column.js'
import { DEFAULT_PARSERS } from './convert.js'
import { readOffsetIndex } from './indexes.js'
import { coalesceByteRanges, prefetchAsyncBuffer, runLimit } from './plan.js'
import { isFlatColumn } from './schema.js'

/**
 * Read a row group from a file-like object.
 *
 * @param {ParquetReadOptions} options
 * @param {GroupPlan} groupPlan
 * @returns {AsyncRowGroup} resolves to column data
 */
export function readRowGroup(options, groupPlan) {
  /** @type {AsyncColumn[]} */
  const asyncColumns = []

  // read all offset indexes, then fetch the selected pages of every column
  // together so neighboring pages share one request instead of one per column
  const pagedChunks = groupPlan.chunks.filter(chunk => 'pageLocations' in chunk || 'offsetIndex' in chunk)
  const prefetchedPages = Promise.all(pagedChunks.map(async chunk => {
    if ('pageLocations' in chunk) return selectedPageRanges(groupPlan, chunk, chunk.pageLocations)
    if (!('offsetIndex' in chunk)) throw new Error('parquet expected offset index')
    const buffer = await options.file.slice(chunk.offsetIndex.startByte, chunk.offsetIndex.endByte)
    const pages = readOffsetIndex({ view: new DataView(buffer), offset: 0 }).page_locations
    return selectedPageRanges(groupPlan, chunk, pages)
  })).then(selections => {
    const ranges = selections.flatMap(selection => selection.fetches)
    const file = prefetchAsyncBuffer(options.file, { fetches: coalesceByteRanges(ranges, 0, runLimit) })
    return { file, selections }
  })

  // read column data
  let pagedChunkIndex = 0
  for (const chunk of groupPlan.chunks) {
    const { path_in_schema: pathInSchema } = chunk.columnMetadata
    const { schemaPath } = chunk
    const columnDecoder = {
      pathInSchema,
      element: schemaPath[schemaPath.length - 1].element,
      schemaPath,
      ...options,
      ...chunk.columnMetadata,
      // merge after options, so a partial parsers object keeps the defaults
      parsers: { ...DEFAULT_PARSERS, ...options.parsers },
    }
    const { startByte, endByte } = chunk.range

    if ('pageLocations' in chunk || 'offsetIndex' in chunk) {
      const chunkIndex = pagedChunkIndex++
      asyncColumns.push({
        pathInSchema,
        data: prefetchedPages.then(({ file, selections }) =>
          readSelectedPages({ ...options, file }, groupPlan, selections[chunkIndex], columnDecoder)
        ),
      })
    } else {
      // full column chunk
      asyncColumns.push({
        pathInSchema,
        data: Promise.resolve(options.file.slice(startByte, endByte))
          .then(buffer => {
            const reader = { view: new DataView(buffer), offset: 0 }
            return readColumn(reader, groupPlan, columnDecoder, options.onPage)
          }),
      })
    }
  }

  return {
    groupStart: groupPlan.groupStart,
    groupRows: groupPlan.groupRows,
    selectStart: groupPlan.selectStart,
    selectEnd: groupPlan.selectEnd,
    asyncColumns,
  }
}

/**
 * Compute the byte ranges needed to read the pages of a column chunk that
 * overlap the group plan's select range [selectStart, selectEnd).
 *
 * @param {GroupPlan} groupPlan
 * @param {ChunkPlan} chunk
 * @param {PageLocation[]} pages
 * @returns {{skipped: number, fetches: ByteRange[]}} rows skipped before the first selected page, and the byte ranges to fetch
 */
function selectedPageRanges(groupPlan, chunk, pages) {
  const { data_page_offset, dictionary_page_offset } = chunk.columnMetadata
  const { selectStart, selectEnd } = groupPlan
  let { startByte, endByte } = chunk.range
  let skipped = -1
  // include dictionary if present, handle polars missing dictionary_page_offset
  const hasDict = dictionary_page_offset || data_page_offset < pages[0].offset
  for (let i = 0; i < pages.length; i++) {
    const page = pages[i]
    const pageStart = Number(page.first_row_index)
    const pageEnd = i + 1 < pages.length
      ? Number(pages[i + 1].first_row_index)
      : groupPlan.groupRows // last page extends to end of row group
    // check if page overlaps with [selectStart, selectEnd)
    if (skipped < 0 && pageEnd > selectStart) {
      startByte = Number(page.offset)
      skipped = pageStart
    }
    if (pageStart < selectEnd) {
      endByte = Number(page.offset) + page.compressed_page_size
    }
  }
  if (skipped < 0) skipped = 0
  if (!hasDict) return { skipped, fetches: [{ startByte, endByte }] }
  // dictionary page is contiguous with the first selected page
  if (!skipped) return { skipped, fetches: [{ startByte: chunk.range.startByte, endByte }] }
  const dictionary = { startByte: chunk.range.startByte, endByte: Number(pages[0].offset) }
  return { skipped, fetches: [dictionary, { startByte, endByte }] }
}

/**
 * Read only the pages of a column chunk that overlap the group plan's select
 * range [selectStart, selectEnd), using page locations from the offset index.
 *
 * @param {ParquetReadOptions} options
 * @param {GroupPlan} groupPlan
 * @param {{skipped: number, fetches: ByteRange[]}} selection from selectedPageRanges
 * @param {ColumnDecoder} columnDecoder
 * @returns {Promise<AsyncPages>}
 */
async function readSelectedPages(options, groupPlan, { skipped, fetches }, columnDecoder) {
  /** @type {DataView} */
  let view
  if (fetches.length > 1) {
    // fetch the dictionary page separately from the selected data pages so
    // the skipped leading pages are not transferred
    const [dictionary, dataPages] = fetches
    const dictLength = dictionary.endByte - dictionary.startByte
    const [dictBuffer, dataBuffer] = await Promise.all([
      options.file.slice(dictionary.startByte, dictionary.endByte),
      options.file.slice(dataPages.startByte, dataPages.endByte),
    ])
    // clamp in case the AsyncBuffer returned more bytes than requested
    const combined = new Uint8Array(dictLength + dataBuffer.byteLength)
    combined.set(new Uint8Array(dictBuffer, 0, dictLength))
    combined.set(new Uint8Array(dataBuffer), dictLength)
    view = new DataView(combined.buffer)
  } else {
    view = new DataView(await options.file.slice(fetches[0].startByte, fetches[0].endByte))
  }
  const reader = { view, offset: 0 }
  // adjust row selection for skipped pages
  const adjustedGroupPlan = skipped ? {
    ...groupPlan,
    groupStart: groupPlan.groupStart + skipped,
    selectStart: groupPlan.selectStart - skipped,
    selectEnd: groupPlan.selectEnd - skipped,
  } : groupPlan
  const column = readColumn(reader, adjustedGroupPlan, columnDecoder, options.onPage)
  return { ...column, skipped: skipped + column.skipped }
}

/**
 * @overload
 * @param {AsyncRowGroup} asyncGroup
 * @param {number} selectStart
 * @param {number} selectEnd
 * @param {string[] | undefined} columns
 * @param {'object'} rowFormat
 * @returns {Promise<Record<string, any>[]>} resolves to row data
 */
/**
 * @overload
 * @param {AsyncRowGroup} asyncGroup
 * @param {number} selectStart
 * @param {number} selectEnd
 * @param {string[] | undefined} columns
 * @param {'array'} [rowFormat]
 * @returns {Promise<any[][]>} resolves to row data
 */
/**
 * @param {AsyncRowGroup} asyncGroup
 * @param {number} selectStart
 * @param {number} selectEnd
 * @param {string[] | undefined} columns
 * @param {'object' | 'array'} [rowFormat]
 * @returns {Promise<Record<string, any>[] | any[][]>} resolves to row data
 */
export async function asyncGroupToRows({ asyncColumns }, selectStart, selectEnd, columns, rowFormat) {
  const asyncPages = await Promise.all(asyncColumns.map(column => column.data))

  // careful mapping of column order for rowFormat: array
  let columnIndexes = asyncColumns.map((_, i) => i)
  if (rowFormat !== 'object') {
    const includedColumnNames = asyncColumns
      .map(child => child.pathInSchema[0])
      .filter(name => !columns || columns.includes(name))
    const columnOrder = columns ?? includedColumnNames
    columnIndexes = columnOrder.map(name => {
      const colIdx = asyncColumns.findIndex(column => column.pathInSchema[0] === name)
      if (colIdx < 0) throw new Error(`parquet column not found: ${name}`)
      return colIdx
    })
  }
  const keys = columnIndexes.map(i => asyncColumns[i].pathInSchema[0])
  const numColumns = columnIndexes.length

  // cursor into each column's pages, so pages are not concatenated
  /** @type {DecodedArray[]} */
  const pages = columnIndexes.map(() => [])
  const pageStarts = columnIndexes.map(i => asyncPages[i].skipped)
  const pageIndexes = columnIndexes.map(() => -1)

  // transpose columns into rows, in runs of rows where every column stays in one page
  /** @type {any[]} */
  const groupData = Array(selectEnd - selectStart)
  let row = selectStart
  while (row < selectEnd) {
    let runEnd = selectEnd
    for (let i = 0; i < numColumns; i++) {
      const { data } = asyncPages[columnIndexes[i]]
      while (row >= pageStarts[i] + pages[i].length && pageIndexes[i] < data.length - 1) {
        pageStarts[i] += pages[i].length
        pages[i] = data[++pageIndexes[i]]
      }
      // rows past the last page are undefined
      const pageEnd = pageStarts[i] + pages[i].length
      if (pageEnd > row && pageEnd < runEnd) runEnd = pageEnd
    }
    if (rowFormat === 'object') {
      for (let r = row; r < runEnd; r++) {
        // return each row as an object
        /** @type {Record<string, any>} */
        const rowData = {}
        for (let i = 0; i < numColumns; i++) {
          rowData[keys[i]] = pages[i][r - pageStarts[i]]
        }
        groupData[r - selectStart] = rowData
      }
    } else {
      for (let r = row; r < runEnd; r++) {
        // return each row as an array
        const rowData = Array(asyncColumns.length)
        for (let i = 0; i < numColumns; i++) {
          rowData[i] = pages[i][r - pageStarts[i]]
        }
        groupData[r - selectStart] = rowData
      }
    }
    row = runEnd
  }
  return groupData
}

/**
 * Assemble physical columns into top-level columns asynchronously.
 *
 * @param {AsyncRowGroup} asyncRowGroup
 * @param {SchemaTree} schemaTree
 * @param {Partial<ParquetParsers>} [parsers]
 * @returns {AsyncRowGroup}
 */
export function assembleAsync(asyncRowGroup, schemaTree, parsers) {
  const { asyncColumns } = asyncRowGroup
  const allParsers = { ...DEFAULT_PARSERS, ...parsers }
  /** @type {AsyncColumn[]} */
  const assembled = []
  for (const child of schemaTree.children) {
    const childColumns = asyncColumns.filter(column => column.pathInSchema[0] === child.element.name)
    if (!childColumns.length) continue
    if (isFlatColumn([schemaTree, child])) {
      assembled.push(childColumns[0])
      continue
    }

    assembled.push({
      pathInSchema: child.path,
      // Promise.all observes every rejection so a sibling failure cannot
      // leak as an unhandledRejection
      data: Promise.all(childColumns.map(c => c.data)).then(resolved => {
        /** @type {Map<string, AsyncPages>} */
        const columns = new Map()
        // Physical pages can cover far more rows than the requested range,
        // and offset-index reads may start each leaf at a different page
        // boundary. Assemble only their common range of selected rows.
        let skipped = asyncRowGroup.selectStart ?? 0
        let end = asyncRowGroup.selectEnd ?? Infinity
        for (let i = 0; i < childColumns.length; i++) {
          const column = resolved[i]
          columns.set(childColumns[i].pathInSchema.join('.'), column)
          skipped = Math.max(skipped, column.skipped)
          end = Math.min(end, column.skipped + (column.numRows ?? 0))
        }
        return { data: [assembleColumn(child, columns, allParsers, skipped, end)], skipped }
      }),
    })
  }
  return { ...asyncRowGroup, asyncColumns: assembled }
}
