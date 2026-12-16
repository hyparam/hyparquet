import fs from 'fs'
import { runInNewContext } from 'node:vm'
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

  it('serves arbitrary subranges of a completed read without caching copies', async () => {
    const data = Uint8Array.of(0, 1, 2, 3, 4, 5)
    const slice = vi.fn((start, end) => Promise.resolve(data.slice(start, end).buffer))
    const file = cachedAsyncBuffer({ byteLength: data.length, slice }, { minSize: 0 })

    const longer = file.slice(-5)
    expect(file.slice(1, 6)).toBe(longer)
    const bytes = await longer
    expect(file.slice(1, 6)).toBe(bytes)
    const interior = file.slice(2, 4)
    expect(new Uint8Array(await interior)).toEqual(Uint8Array.of(2, 3))
    expect(await file.slice(2, 4)).not.toBe(await interior)
    expect(new Uint8Array(await file.slice(1, 3))).toEqual(Uint8Array.of(1, 2))
    expect(new Uint8Array(await file.slice(-2))).toEqual(Uint8Array.of(4, 5))
    expect(slice).toHaveBeenCalledTimes(1)
  })

  it('serves cached subranges when slice returns a promise from another realm', async () => {
    const ForeignPromise = runInNewContext('Promise')
    const data = Uint8Array.of(0, 1, 2, 3)
    const slice = vi.fn((start, end) => ForeignPromise.resolve(data.slice(start, end).buffer))
    const file = cachedAsyncBuffer({ byteLength: data.length, slice }, { minSize: 0 })

    await file.slice(0, 4)
    expect(new Uint8Array(await file.slice(1, 3))).toEqual(Uint8Array.of(1, 2))
    expect(slice).toHaveBeenCalledTimes(1)
  })

  it('does not make a small read wait on a larger in-flight read', async () => {
    const data = Uint8Array.of(0, 1, 2, 3, 4, 5)
    /** @type {(() => void)[]} */
    const release = []
    const slice = vi.fn((start, end) => new Promise(resolve => {
      release.push(() => resolve(data.slice(start, end).buffer))
    }))
    const file = cachedAsyncBuffer({ byteLength: data.length, slice }, { minSize: 0 })

    const large = file.slice(0, 6)
    const small = file.slice(2, 4)
    expect(file.slice(2, 4)).toBe(small) // same in-flight range is shared
    expect(slice).toHaveBeenCalledTimes(2)
    release[1]()
    expect(new Uint8Array(await small)).toEqual(Uint8Array.of(2, 3))
    release[0]()
    await large
    // the larger read replaces the smaller one
    expect(new Uint8Array(await file.slice(2, 4))).toEqual(Uint8Array.of(2, 3))
    expect(new Uint8Array(await file.slice(1, 5))).toEqual(Uint8Array.of(1, 2, 3, 4))
    expect(slice).toHaveBeenCalledTimes(2)
  })

  it('keeps the covering range when a smaller read finishes last', async () => {
    const data = Uint8Array.of(0, 1, 2, 3, 4, 5)
    const slice = vi.fn((start, end) => Promise.resolve(data.slice(start, end).buffer))
    const file = cachedAsyncBuffer({ byteLength: data.length, slice }, { minSize: 0 })

    const footer = await file.slice(-2)
    await file.slice(0, 1)
    const large = file.slice(1, 4)
    const small = file.slice(2, 3)
    await Promise.all([large, small])
    expect(new Uint8Array(await file.slice(2, 4))).toEqual(data.slice(2, 4))
    expect(file.slice(4, 6)).toBe(footer)
    expect(slice).toHaveBeenCalledTimes(4)
  })

  it('keeps completed ranges when a larger covering read fails', async () => {
    const slice = vi.fn()
      .mockResolvedValueOnce(Uint8Array.of(4, 5).buffer)
      .mockRejectedValueOnce(new Error('failed'))
    const file = cachedAsyncBuffer({ byteLength: 10, slice }, { minSize: 0 })
    await file.slice(4, 6)
    await expect(file.slice(0, 10)).rejects.toThrow('failed')
    expect(new Uint8Array(await file.slice(4, 6))).toEqual(Uint8Array.of(4, 5))
    expect(slice).toHaveBeenCalledTimes(2)
  })

  it('keeps partial overlaps and replaces contained ranges in any insertion order', async () => {
    const data = Uint8Array.from({ length: 32 }, (_, i) => i)
    const slice = vi.fn((start, end) => data.slice(start, end).buffer)
    const file = cachedAsyncBuffer({ byteLength: data.length, slice }, { minSize: 0 })

    const right = await file.slice(16, 24)
    const left = await file.slice(0, 8)
    await file.slice(4, 10)
    await file.slice(12, 16)
    const middle = await file.slice(4, 20)
    expect(file.slice(0, 8)).toBe(left)
    expect(file.slice(16, 24)).toBe(right)
    expect(file.slice(4, 20)).toBe(middle)
    expect(new Uint8Array(await file.slice(6, 19))).toEqual(data.slice(6, 19))
    expect(new Uint8Array(await file.slice(4, 10))).toEqual(data.slice(4, 10))
    expect(slice).toHaveBeenCalledTimes(5)
    const whole = await file.slice(0)
    expect(file.slice(-32)).toBe(whole)
    expect(new Uint8Array(await file.slice(3, 28))).toEqual(data.slice(3, 28))
    expect(slice).toHaveBeenCalledTimes(6)
  })

  it('returns synchronous reads without wrapping them in a promise', async () => {
    const data = Uint8Array.of(0, 1, 2, 3, 4, 5)
    const slice = vi.fn((start, end) => data.slice(start, end).buffer)
    const file = cachedAsyncBuffer({ byteLength: data.length, slice }, { minSize: 0 })

    const first = file.slice(0, 4)
    expect(first).toBeInstanceOf(ArrayBuffer)
    expect(file.slice(0, 4)).toBe(first)
    const inner = file.slice(1, 3)
    expect(inner).toBeInstanceOf(ArrayBuffer)
    expect(new Uint8Array(await inner)).toEqual(Uint8Array.of(1, 2))
    expect(slice).toHaveBeenCalledTimes(1)
  })

  it('does not let a failed covering read block future subranges', async () => {
    const slice = vi.fn().mockRejectedValueOnce(new Error('failed')).mockResolvedValue(new ArrayBuffer(2))
    const file = cachedAsyncBuffer({ byteLength: 10, slice }, { minSize: 0 })
    await expect(file.slice(0, 10)).rejects.toThrow('failed')
    expect((await file.slice(2, 4)).byteLength).toBe(2)
    expect(slice).toHaveBeenCalledTimes(2)
  })

  it('validates ranges before looking for a covering read', () => {
    const file = cachedAsyncBuffer(new ArrayBuffer(10), { minSize: 0 })
    file.slice(0)
    expect(() => file.slice(-2, 4)).toThrow('invalid suffix range')
    expect(() => file.slice(4, 2)).toThrow('invalid empty range')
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

    const slice1 = await cachedFile.slice(0, 100)
    expect(slice1.byteLength).toBe(100)
    const slice2 = await cachedFile.slice(0, 100)
    expect(slice).toHaveBeenCalledTimes(1)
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
