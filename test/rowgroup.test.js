import { describe, expect, it } from 'vitest'
import { assembleAsync, asyncGroupToRows } from '../src/rowgroup.js'
import { parquetSchema } from '../src/metadata.js'

/** @import {SchemaTree} from '../src/types.js' */

// required leaves have no levels
const levels = { definitionLevels: new Uint8Array(0), repetitionLevels: new Uint8Array(0) }

describe('assembleAsync', () => {
  it('slices physical children before decoding nested variants', async () => {
    const schemaTree = parquetSchema({ schema: [
      { name: 'schema', num_children: 1 },
      { name: 'payload', num_children: 2, repetition_type: 'REQUIRED', logical_type: { type: 'VARIANT' } },
      { name: 'metadata', type: 'BYTE_ARRAY', repetition_type: 'REQUIRED' },
      { name: 'value', type: 'BYTE_ARRAY', repetition_type: 'REQUIRED' },
    ] })
    const valid = Uint8Array.from([0x11, 0x00, 0x00])
    // These unselected values must never reach the VARIANT decoder. This
    // also catches an implementation that decodes everything and slices later.
    const invalid = Uint8Array.from([0xff])
    const hi = Uint8Array.from([0x09, 0x68, 0x69])
    const group = {
      groupStart: 100,
      groupRows: 5,
      selectStart: 2,
      selectEnd: 3,
      asyncColumns: [
        { pathInSchema: ['payload', 'metadata'], data: Promise.resolve({ skipped: 1, numRows: 4, data: [[invalid, valid, invalid, invalid]], ...levels }) },
        { pathInSchema: ['payload', 'value'], data: Promise.resolve({ skipped: 0, numRows: 5, data: [[hi, hi, hi, hi, hi]], ...levels }) },
      ],
    }
    const assembled = assembleAsync(group, schemaTree)
    const column = await assembled.asyncColumns[0].data
    expect(column).toEqual({ skipped: 2, data: [['hi']] })
    expect(await asyncGroupToRows(assembled, 2, 3, undefined, 'object'))
      .toEqual([{ payload: 'hi' }])
  })

  it('aligns nested child columns and preserves their skipped row offset', async () => {
    /** @type {SchemaTree} */
    const schemaTree = {
      count: 4,
      element: { name: 'schema', num_children: 1, repetition_type: 'REQUIRED' },
      path: [],
      children: [{
        count: 3,
        element: { name: 'details', num_children: 2, repetition_type: 'REQUIRED' },
        path: ['details'],
        children: [
          {
            count: 1,
            element: { name: 'left', repetition_type: 'REQUIRED', type: 'INT32' },
            path: ['details', 'left'],
            children: [],
          },
          {
            count: 1,
            element: { name: 'right', repetition_type: 'REQUIRED', type: 'INT32' },
            path: ['details', 'right'],
            children: [],
          },
        ],
      }],
    }
    const asyncRowGroup = {
      groupStart: 0,
      groupRows: 5,
      selectStart: 2,
      selectEnd: 5,
      asyncColumns: [
        {
          pathInSchema: ['details', 'left'],
          data: Promise.resolve({ skipped: 2, numRows: 3, data: [[20, 30, 40]], ...levels }),
        },
        {
          pathInSchema: ['details', 'right'],
          data: Promise.resolve({ skipped: 1, numRows: 4, data: [[10, 20, 30, 40]], ...levels }),
        },
      ],
    }

    const assembled = assembleAsync(asyncRowGroup, schemaTree)
    const rows = await asyncGroupToRows(assembled, 2, 5, undefined, 'object')

    expect(rows).toEqual([
      { details: { left: 20, right: 20 } },
      { details: { left: 30, right: 30 } },
      { details: { left: 40, right: 40 } },
    ])
  })
})

describe('asyncGroupToRows', () => {
  it('transposes columns whose page boundaries do not line up', async () => {
    const group = {
      groupStart: 0,
      groupRows: 8,
      asyncColumns: [
        { pathInSchema: ['a'], data: Promise.resolve({ skipped: 0, data: [[0, 1, 2], new Int32Array([3, 4]), [], [5, 6, 7]] }) },
        { pathInSchema: ['b'], data: Promise.resolve({ skipped: 1, data: [['b1'], ['b2', 'b3', 'b4', 'b5'], ['b6', 'b7']] }) },
        { pathInSchema: ['c'], data: Promise.resolve({ skipped: 0, data: [[true, false, true, false, true, false]] }) },
      ],
    }
    expect(await asyncGroupToRows(group, 0, 8, undefined, 'object')).toEqual([
      { a: 0, b: undefined, c: true },
      { a: 1, b: 'b1', c: false },
      { a: 2, b: 'b2', c: true },
      { a: 3, b: 'b3', c: false },
      { a: 4, b: 'b4', c: true },
      { a: 5, b: 'b5', c: false },
      { a: 6, b: 'b6', c: undefined },
      { a: 7, b: 'b7', c: undefined },
    ])
    const rows = await asyncGroupToRows(group, 2, 6, ['c', 'a'], 'array')
    expect(rows.map(row => row.slice(0, 2))).toEqual([
      [true, 2],
      [false, 3],
      [true, 4],
      [false, 5],
    ])
  })
})
