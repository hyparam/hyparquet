import fs from 'fs'
import { describe, expect, it, vi } from 'vitest'
import { parquetReadObjects } from '../src/index.js'
import { asyncBufferFromBlob, cachedAsyncBuffer } from '../src/utils.js'

describe('cachedAsyncBuffer', () => {
  it('caches slices of a file to avoid multiple reads', async () => {
    const slice = vi.fn(async (start, end) => {
      // Simulate an async slice operation
      await new Promise(resolve => setTimeout(resolve, 10))
      if (end === undefined) end = 1000
      if (start < 0) start = Math.max(0, 1000 + start)
      const buffer = new ArrayBuffer(end - start)
      return buffer
    })
    const cachedFile = cachedAsyncBuffer(
      { byteLength: 1000, slice },
      { minSize: 0 }
    )

    // Test cache miss
    const slice1 = await cachedFile.slice(0, 100)
    expect(slice).toHaveBeenCalledTimes(1)
    expect(slice1.byteLength).toBe(100)

    // Test cache hit for the same range
    const slice2 = await cachedFile.slice(0, 100)
    expect(slice).toHaveBeenCalledTimes(1) // No additional call
    expect(slice2).toBe(slice1) // Exact same object from cache

    // Test cache with undefined end, should use byteLength as end
    const slice3 = await cachedFile.slice(900)
    expect(slice).toHaveBeenCalledTimes(2)
    expect(slice3.byteLength).toBe(100)

    // Test cache hit for suffix-range
    const slice4 = await cachedFile.slice(-100)
    expect(slice).toHaveBeenCalledTimes(2)
    expect(slice4).toBe(slice3)

    // Verify that asking for the same end implicitly gets from cache
    const slice5 = await cachedFile.slice(900, 1000)
    expect(slice).toHaveBeenCalledTimes(2)
    expect(slice5).toBe(slice3)
  })

  it('caches whole file if it is smaller than minSize', async () => {
    const slice = vi.fn(async (start, end) => {
      // Simulate an async slice operation
      await new Promise(resolve => setTimeout(resolve, 10))
      if (end === undefined) end = 1000
      if (start < 0) start = Math.max(0, 1000 + start)
      const buffer = new ArrayBuffer(end - start)
      return buffer
    })
    const cachedFile = cachedAsyncBuffer({ byteLength: 1000, slice })

    // Test cache miss
    const slice1 = await cachedFile.slice(0, 100)
    expect(slice).toHaveBeenCalledTimes(1)
    expect(slice1.byteLength).toBe(100)

    // Test cache hit for the same range
    const slice2 = await cachedFile.slice(0, 100)
    expect(slice).toHaveBeenCalledTimes(1) // No additional call
    expect(slice2).toEqual(slice1) // Same data
    expect(slice2).not.toBe(slice1) // Different object

    // Test cache with undefined end, should use byteLength as end
    const slice3 = await cachedFile.slice(900)
    expect(slice).toHaveBeenCalledTimes(1)
    expect(slice3.byteLength).toBe(100)

    // Test cache hit for suffix-range
    const slice4 = await cachedFile.slice(-100)
    expect(slice).toHaveBeenCalledTimes(1)
    expect(slice4).toEqual(slice3)
    expect(slice4).not.toBe(slice3)

    // Verify that asking for the same end implicitly gets from cache
    const slice5 = await cachedFile.slice(900, 1000)
    expect(slice).toHaveBeenCalledTimes(1)
    expect(slice5).toEqual(slice3)
    expect(slice5).not.toBe(slice3)
  })
})

describe('asyncBufferFromBlob', () => {
  const bytes = fs.readFileSync('test/files/alpha.parquet')

  it('uses the blob size as byteLength', () => {
    const file = asyncBufferFromBlob(new Blob([bytes]))
    expect(file.byteLength).toBe(bytes.length)
  })

  it('uses end-exclusive slice ranges', async () => {
    const file = asyncBufferFromBlob(new Blob([bytes]))
    expect(new Uint8Array(await file.slice(0, 4))).toEqual(new Uint8Array([80, 65, 82, 49]))
    expect(new Uint8Array(await file.slice(file.byteLength - 4))).toEqual(new Uint8Array([80, 65, 82, 49]))
  })

  it('returns an empty ArrayBuffer for zero-length slices', async () => {
    const file = asyncBufferFromBlob(new Blob([bytes]))
    await expect(file.slice(0, 0)).resolves.toEqual(new ArrayBuffer(0))
    await expect(file.slice(file.byteLength, file.byteLength)).resolves.toEqual(new ArrayBuffer(0))
  })

  it('reads a parquet file from a Blob or File', async () => {
    const fromBlob = await parquetReadObjects({ file: asyncBufferFromBlob(new Blob([bytes])) })
    const fromFile = await parquetReadObjects({ file: asyncBufferFromBlob(new File([bytes], 'alpha.parquet')) })
    expect(fromBlob.length).toBe(676)
    expect(fromFile).toEqual(fromBlob)
  })
})
