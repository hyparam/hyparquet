import { describe, expect, it } from 'vitest'
import { asyncBufferFromFile, parquetRead, parquetReadObjects } from '../src/node.js'

/** @import {ColumnData, DictionaryColumnData, DictionaryParquetReadOptions, ParquetRow} from '../src/types.js' */

/**
 * @param {Omit<DictionaryParquetReadOptions, 'chunkFormat' | 'onChunk'>} options
 * @returns {Promise<(ColumnData | DictionaryColumnData)[]>}
 */
async function readChunks(options) {
  /** @type {(ColumnData | DictionaryColumnData)[]} */
  const chunks = []
  await parquetRead({ ...options, chunkFormat: 'dictionary', onChunk(chunk) { chunks.push(chunk) } })
  return chunks.sort((a, b) => a.rowStart - b.rowStart)
}

/**
 * @param {(ColumnData | DictionaryColumnData)[]} chunks
 * @param {ParquetRow[]} expected
 * @param {number} [start]
 */
function expectRows(chunks, expected, start = 0) {
  /** @type {ParquetRow[]} */
  const rows = expected.map(() => ({}))
  for (const chunk of chunks) {
    const data = 'dictionary' in chunk ? chunk.indices : chunk.columnData
    expect(data.length).toBe(chunk.rowEnd - chunk.rowStart)
    for (let i = 0; i < data.length; i++) {
      const row = rows[chunk.rowStart + i - start]
      if (!row) continue // A selected page can include rows outside the requested range.
      expect(Object.hasOwn(row, chunk.columnName)).toBe(false)
      if ('dictionary' in chunk) {
        const mask = 1 << (i & 7)
        const valid = !chunk.validity || Boolean(chunk.validity[i >>> 3] & mask)
        row[chunk.columnName] = valid ? chunk.dictionary[chunk.indices[i]] : null
      } else {
        row[chunk.columnName] = chunk.columnData[i]
      }
    }
  }
  expect(rows).toEqual(expected)
}

describe('parquetRead dictionary chunks', () => {
  // PyArrow V2 pages of eight rows. The label dictionary exceeds its 96-byte
  // limit after the first page in each row group, so later label pages are plain.
  const mixedFixture = 'test/files/dictionary-chunks/mixed_offset_indexed.parquet'

  it('preserves local dictionaries and nulls alongside plain and nested spans', async () => {
    const file = await asyncBufferFromFile(mixedFixture)
    const chunks = await readChunks({ file })
    expectRows(chunks, await parquetReadObjects({ file }))

    const labels = chunks.filter(chunk => chunk.columnName === 'label')
    const labelDictionaries = labels.filter(chunk => 'dictionary' in chunk)
    expect(labelDictionaries.map(chunk => chunk.rowStart)).toEqual([0, 64])
    expect(labelDictionaries.map(chunk => chunk.dictionary[0])).toEqual(['first', 'second'])
    expect(labelDictionaries[0].validity).toEqual(Uint8Array.of(0b10111101))
    expect(labels.some(chunk => 'columnData' in chunk)).toBe(true)
    expect(chunks.filter(chunk => 'columnData' in chunk && chunk.columnName === 'record')).toHaveLength(2)

    const ids = chunks.filter(chunk => chunk.columnName === 'id').filter(chunk => 'dictionary' in chunk)
    expect(ids[0].dictionary).toContain(9007199254740993n)
    expect(ids[1].dictionary).toBe(ids[0].dictionary)
    expect(ids.find(chunk => chunk.rowStart === 16)?.validity).toEqual(Uint8Array.of(0))
  })

  it('keeps physical offsets across an indexed range with mixed pages', async () => {
    const file = await asyncBufferFromFile(mixedFixture)
    const rowStart = 62
    const rowEnd = 75
    const chunks = await readChunks({ file, rowStart, rowEnd, useOffsetIndex: true })
    expectRows(chunks, await parquetReadObjects({ file, rowStart, rowEnd }), rowStart)
    expect(chunks.filter(chunk => chunk.columnName === 'label').map(chunk => [chunk.rowStart, chunk.rowEnd, 'dictionary' in chunk])).toEqual([
      [56, 64, false],
      [64, 72, true],
      [72, 80, false],
    ])
  })

  it('preserves legacy PLAIN_DICTIONARY pages', async () => {
    const file = await asyncBufferFromFile('test/files/plain-dict-uncompressed-checksum.parquet')
    const columns = ['long_field']
    const chunks = await readChunks({ file, columns })
    expect(chunks[0]).toHaveProperty('indices', expect.any(Uint8Array))
    expect(chunks[0]).not.toHaveProperty('validity')
    expectRows(chunks, await parquetReadObjects({ file, columns }))
  })

  it('keeps parser-returned byte views within the dictionary page', async () => {
    const file = await asyncBufferFromFile(mixedFixture)
    const chunks = await readChunks({
      file,
      columns: ['label'],
      rowEnd: 1,
      parsers: { stringFromBytes: bytes => bytes },
    })
    const chunk = chunks[0]
    if (!('dictionary' in chunk)) throw new Error('expected dictionary indices')
    const entries = chunk.dictionary
    if (!Array.isArray(entries)) throw new Error('expected byte-array entries')
    const pageSize = entries.reduce((size, entry) => size + 4 + entry.byteLength, 0)
    expect(entries[0].buffer.byteLength).toBe(pageSize)
    expect(entries.every(entry => entry.buffer === entries[0].buffer)).toBe(true)
  })

  it('rejects when a dictionary chunk callback throws synchronously', async () => {
    const file = await asyncBufferFromFile(mixedFixture)
    const err = new Error('consumer failed')
    await expect(parquetRead({
      file,
      columns: ['id'],
      chunkFormat: 'dictionary',
      onChunk() { throw err },
    })).rejects.toBe(err)
  })

  it('rejects when a dictionary chunk callback fails asynchronously', async () => {
    const file = await asyncBufferFromFile(mixedFixture)
    const err = new Error('consumer failed')
    await expect(parquetRead({
      file,
      columns: ['id'],
      chunkFormat: 'dictionary',
      async onChunk() {
        await Promise.resolve()
        throw err
      },
    })).rejects.toBe(err)
  })
})
