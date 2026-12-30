import fs from 'fs'
import { describe, expect, it, vi } from 'vitest'
import { parquetMetadataAsync } from '../src/metadata.js'
import { asyncBufferFromUrl, byteLengthFromUrl, cachedAsyncBuffer, concat, equals, flatten, toJson } from '../src/utils.js'

describe('toJson', () => {
  it('convert undefined to null', () => {
    expect(toJson(undefined)).toBe(null)
    expect(toJson(null)).toBe(null)
  })

  it('convert bigint to number', () => {
    expect(toJson(123n)).toBe(123)
    expect(toJson([123n, 456n])).toEqual([123, 456])
    expect(toJson({ a: 123n, b: { c: 456n } })).toEqual({ a: 123, b: { c: 456 } })
  })

  it('convert Uint8Array to array of numbers', () => {
    expect(toJson(new Uint8Array([1, 2, 3]))).toEqual([1, 2, 3])
  })

  it('convert Date to ISO string', () => {
    const date = new Date('2023-05-27T00:00:00Z')
    expect(toJson(date)).toBe(date.toISOString())
  })

  it('ignore undefined properties in objects', () => {
    expect(toJson({ a: undefined, b: 123n })).toEqual({ b: 123 })
  })

  it('return null in objects unchanged', () => {
    expect(toJson({ a: null })).toEqual({ a: null })
    expect(toJson([null])).toEqual([null])
  })

  it('return other types unchanged', () => {
    expect(toJson('string')).toBe('string')
    expect(toJson(123)).toBe(123)
    expect(toJson(true)).toBe(true)
  })
})

describe('byteLengthFromUrl', () => {
  it('returns the byte length from Content-Length header', async () => {
    global.fetch = vi.fn().mockResolvedValueOnce({
      ok: true,
      headers: new Map([['Content-Length', '1024']]),
    })

    const result = await byteLengthFromUrl('https://example.com')
    expect(result).toBe(1024)
    expect(fetch).toHaveBeenCalledWith('https://example.com', { method: 'HEAD' })
  })

  it('throws an error if the response is not ok', async () => {
    global.fetch = vi.fn().mockResolvedValueOnce({ ok: false, status: 404 })

    await expect(byteLengthFromUrl('https://example.com')).rejects.toThrow('fetch head failed 404')
  })

  it('falls back to GET with range if Content-Length header is missing from HEAD', async () => {
    const customFetch = vi.fn()
      .mockResolvedValueOnce({
        ok: true,
        headers: new Map(),
      })
      .mockResolvedValueOnce({
        ok: true,
        status: 206,
        headers: new Map([['Content-Range', 'bytes 0-0/2048']]),
      })

    const result = await byteLengthFromUrl('https://example.com', undefined, customFetch)
    expect(result).toBe(2048)
    expect(customFetch).toHaveBeenCalledTimes(2)
  })


  it ('passes authentication headers', async () => {
    global.fetch = vi.fn().mockImplementation((_url, options) => {
      if (new Headers(options.headers).get('Authorization') !== 'Bearer token') {
        return Promise.resolve({ ok: false, status: 401 })}
      return Promise.resolve({
        ok: true,
        headers: new Map([['Content-Length', '1024']]),
      })

    })

    const result = await byteLengthFromUrl('https://example.com', { headers: { Authorization: 'Bearer token' } } )
    expect(result).toBe(1024)
    expect(fetch).toHaveBeenCalledWith('https://example.com', { method: 'HEAD', headers: { Authorization: 'Bearer token' } })

    await expect(byteLengthFromUrl('https://example.com')).rejects.toThrow('fetch head failed 401')
  })

  it ('uses the provided fetch function, along with requestInit if passed', async () => {
    const customFetch = vi.fn().mockResolvedValueOnce({
      ok: true,
      headers: new Map([['Content-Length', '2048']]),
    })

    const requestInit = { headers: { authorization: 'Bearer token' } }
    const result = await byteLengthFromUrl('https://example.com', requestInit, customFetch)
    expect(result).toBe(2048)
    expect(customFetch).toHaveBeenCalledWith('https://example.com', { ...requestInit, method: 'HEAD' })
  })

  it('falls back to ranged GET when HEAD returns 403', async () => {
    const customFetch = vi.fn()
      .mockResolvedValueOnce({ ok: false, status: 403 })
      .mockResolvedValueOnce({
        ok: true,
        status: 206,
        headers: new Map([['Content-Range', 'bytes 0-0/9446073']]),
      })

    const result = await byteLengthFromUrl('https://example.com', undefined, customFetch)
    expect(result).toBe(9446073)
    expect(customFetch).toHaveBeenCalledTimes(2)
    expect(customFetch).toHaveBeenNthCalledWith(1, 'https://example.com', { method: 'HEAD' })
  })

  it('fallback throws error if Content-Range header is missing on 206 response', async () => {
    const customFetch = vi.fn()
      .mockResolvedValueOnce({ ok: false, status: 403 })
      .mockResolvedValueOnce({
        ok: true,
        status: 206,
        headers: new Map(),
      })

    await expect(byteLengthFromUrl('https://example.com', undefined, customFetch)).rejects.toThrow('missing content-range header')
  })

  it('fallback throws error if Content-Range header is invalid', async () => {
    const customFetch = vi.fn()
      .mockResolvedValueOnce({ ok: false, status: 403 })
      .mockResolvedValueOnce({
        ok: true,
        status: 206,
        headers: new Map([['Content-Range', 'invalid format']]),
      })

    await expect(byteLengthFromUrl('https://example.com', undefined, customFetch)).rejects.toThrow('invalid content-range header')
  })

  it('fallback uses Content-Length when server returns 200 (Range not supported)', async () => {
    const mockArrayBuffer = new ArrayBuffer(5242880)

    const customFetch = vi.fn()
      .mockResolvedValueOnce({ ok: false, status: 403 })
      .mockResolvedValueOnce({
        ok: true,
        status: 200,
        headers: new Map([['Content-Length', '5242880']]),
        arrayBuffer: () => Promise.resolve(mockArrayBuffer),
      })

    const result = await byteLengthFromUrl('https://example.com', undefined, customFetch)
    expect(result).toBe(5242880)
  })

  it('fallback throws error when server returns 200 without Content-Length', async () => {
    const customFetch = vi.fn()
      .mockResolvedValueOnce({ ok: false, status: 403 })
      .mockResolvedValueOnce({
        ok: true,
        status: 200,
        headers: new Map(),
        body: null,
      })

    await expect(byteLengthFromUrl('https://example.com', undefined, customFetch)).rejects.toThrow(
      'server does not support range requests and missing content-length'
    )
  })

  describe('fetch with AbortController', () => {
    it('aborts request when server returns 200 with Content-Length', async () => {
      let capturedSignal = null

      const customFetch = vi.fn()
        .mockResolvedValueOnce({ ok: false, status: 403 }) // HEAD fails
        .mockImplementation((url, options) => { // GET returns 200
          capturedSignal = options.signal
          return Promise.resolve({
            ok: true,
            status: 200,
            headers: new Map([['Content-Length', '5242880']]),
          })
        })

      const result = await byteLengthFromUrl('https://example.com', undefined, customFetch)
      expect(result).toBe(5242880)
      expect(capturedSignal).toBeDefined()
      // @ts-ignore - capturedSignal is assigned in the mock
      expect(capturedSignal.aborted).toBe(true)
    })

    it('does not abort when server returns 206', async () => {
      let capturedSignal = null

      const customFetch = vi.fn()
        .mockResolvedValueOnce({ ok: false, status: 403 }) // HEAD fails
        .mockImplementation((url, options) => { // GET returns 206
          capturedSignal = options.signal
          return Promise.resolve({
            ok: true,
            status: 206,
            headers: new Map([['Content-Range', 'bytes 0-0/9446073']]),
          })
        })

      const result = await byteLengthFromUrl('https://example.com', undefined, customFetch)
      expect(result).toBe(9446073)
      expect(capturedSignal).toBeDefined()
      // @ts-ignore - capturedSignal is assigned in the mock
      expect(capturedSignal.aborted).toBe(false)
    })

    it('passes abort signal to fetch', async () => {
      const customFetch = vi.fn()
        .mockResolvedValueOnce({ ok: false, status: 403 }) // HEAD fails
        .mockResolvedValueOnce({ // GET returns 206
          ok: true,
          status: 206,
          headers: new Map([['Content-Range', 'bytes 0-0/1024']]),
        })

      await byteLengthFromUrl('https://example.com', undefined, customFetch)

      // Check second call (the GET with range)
      const secondCallArgs = customFetch.mock.calls[1]
      expect(secondCallArgs[1]).toHaveProperty('signal')
      expect(secondCallArgs[1].signal).toBeInstanceOf(AbortSignal)
    })
  })
})

describe('asyncBufferFromUrl', () => {
  it('creates an AsyncBuffer with the correct byte length', async () => {
    global.fetch = vi.fn()
      .mockResolvedValueOnce({
        ok: true,
        headers: new Map([['Content-Length', '1024']]),
      })

    const buffer = await asyncBufferFromUrl({ url: 'https://example.com' })
    expect(buffer.byteLength).toBe(1024)
  })

  it('uses provided byte length if given', async () => {
    global.fetch = vi.fn()
    const buffer = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 2048 })
    expect(buffer.byteLength).toBe(2048)
    expect(fetch).not.toHaveBeenCalled()
  })

  it('slice method fetches correct byte range', async () => {
    const mockArrayBuffer = new ArrayBuffer(100)
    global.fetch = vi.fn().mockResolvedValueOnce({
      ok: true,
      body: {},
      status: 206,
      arrayBuffer: () => Promise.resolve(mockArrayBuffer),
    })

    const buffer = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 1024 })
    const result = await buffer.slice(0, 100)

    expect(result).toBe(mockArrayBuffer)
    expect(fetch).toHaveBeenCalledWith('https://example.com', {
      headers: new Headers({ Range: 'bytes=0-99' }),
    })
  })

  it('slice method handles undefined end parameter', async () => {
    const mockArrayBuffer = new ArrayBuffer(100)
    global.fetch = vi.fn().mockResolvedValueOnce({
      ok: true,
      body: {},
      status: 206,
      arrayBuffer: () => Promise.resolve(mockArrayBuffer),
    })

    const buffer = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 1024 })
    await buffer.slice(100)

    expect(fetch).toHaveBeenCalledWith('https://example.com', {
      headers: new Headers({ Range: 'bytes=100-' }),
    })
  })

  it('slice method throws an error if fetch fails', async () => {
    global.fetch = vi.fn().mockResolvedValueOnce({ ok: false, status: 404 })

    const buffer = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 1024 })
    await expect(buffer.slice(0, 100)).rejects.toThrow('fetch failed 404')
  })

  it('slice method throws an error for unexpected status code', async () => {
    global.fetch = vi.fn().mockResolvedValueOnce({ ok: true, body: {}, status: 204 })

    const buffer = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 1024 })
    await expect(buffer.slice(0, 100)).rejects.toThrow('fetch received unexpected status code 204')
  })

  it('passes authentication headers to get the byteLength', async () => {
    global.fetch = vi.fn().mockImplementation((_url, options) => {
      if (new Headers(options.headers).get('Authorization') !== 'Bearer token') {
        return Promise.resolve({ ok: false, status: 401 })
      }
      return Promise.resolve({
        ok: true,
        headers: new Map([['Content-Length', '1024']]),
      })
    })

    await expect(asyncBufferFromUrl({ url: 'https://example.com' }))
      .rejects.toThrow('fetch head failed 401')

    const buffer = await asyncBufferFromUrl({ url: 'https://example.com', requestInit: { headers: { Authorization: 'Bearer token' } } } )
    expect(buffer.byteLength).toBe(1024)
  })

  it ('passes authentication headers to fetch byte range', async () => {
    const mockArrayBuffer = new ArrayBuffer(100)
    global.fetch = vi.fn().mockImplementation((_url, options) => {
      if (new Headers(options.headers).get('Authorization') !== 'Bearer token') {
        return Promise.resolve({ ok: false, status: 401 })
      }
      if (options.headers.get('Range') !== 'bytes=0-99') {
        return Promise.resolve({ ok: false, status: 404 })
      }
      return Promise.resolve({
        ok: true,
        body: {},
        status: 206,
        arrayBuffer: () => Promise.resolve(mockArrayBuffer),
      })
    })

    const noHeaders = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 1024 })
    await expect(noHeaders.slice(0, 100)).rejects.toThrow('fetch failed 401')

    const withHeaders = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 1024, requestInit: { headers: { Authorization: 'Bearer token' } } } )
    await expect(withHeaders.slice(0, 100)).resolves.toBe(mockArrayBuffer)

    await expect(withHeaders.slice(0, 10)).rejects.toThrow('fetch failed 404')
  })

  describe('when range requests are unsupported', () => {
    it('creates an AsyncBuffer with the correct byte length', async () => {
      const mockArrayBuffer = new ArrayBuffer(1024)
      global.fetch = vi.fn().mockResolvedValueOnce({
        ok: true,
        status: 200,
        body: {},
        arrayBuffer: () => Promise.resolve(mockArrayBuffer),
      })

      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 1024 })
      const chunk = await buffer.slice(0, 100)

      expect(fetch).toHaveBeenCalledWith('https://example.com', {
        headers: new Headers({ Range: 'bytes=0-99' }),
      })

      expect(chunk.byteLength).toBe(100)
    })

    it('does not make multiple requests for multiple slices', async () => {
      const mockArrayBuffer = new ArrayBuffer(1024)
      global.fetch = vi.fn().mockResolvedValueOnce({
        ok: true,
        status: 200,
        body: {},
        arrayBuffer: () => Promise.resolve(mockArrayBuffer),
      })

      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 1024 })

      await buffer.slice(0, 100)
      await buffer.slice(550, 600)

      expect(fetch).toBeCalledTimes(1)
    })
  })

  describe('with suffixRange', () => {
    const bytes = new Uint8Array(3000).map((_, i) => i % 251)

    it('gets the byte length and last bytes in one request', async () => {
      global.fetch = vi.fn().mockResolvedValueOnce({
        ok: true,
        status: 206,
        body: {},
        headers: new Map([['Content-Range', 'bytes 0-2999/3000']]),
        arrayBuffer: () => Promise.resolve(bytes.buffer.slice(0)),
      })

      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', suffixRange: true })
      expect(buffer.byteLength).toBe(3000)
      expect(fetch).toHaveBeenCalledWith('https://example.com', {
        headers: new Headers({ Range: 'bytes=-524288' }),
      })

      expect(new Uint8Array(await buffer.slice(2990, 3000))).toEqual(bytes.slice(2990, 3000))
      expect(new Uint8Array(await buffer.slice(100))).toEqual(bytes.slice(100))
      expect(fetch).toBeCalledTimes(1)
    })

    it('fetches bytes before the last bytes with range requests', async () => {
      global.fetch = vi.fn()
        .mockResolvedValueOnce({
          ok: true,
          status: 206,
          body: {},
          headers: new Map([['Content-Range', 'bytes 2000-2999/3000']]),
          arrayBuffer: () => Promise.resolve(bytes.buffer.slice(2000)),
        })
        .mockResolvedValueOnce({
          ok: true,
          status: 206,
          body: {},
          arrayBuffer: () => Promise.resolve(bytes.buffer.slice(0, 100)),
        })

      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', suffixRange: true })
      expect(buffer.byteLength).toBe(3000)
      expect(new Uint8Array(await buffer.slice(2500, 2600))).toEqual(bytes.slice(2500, 2600))
      expect(fetch).toBeCalledTimes(1)

      await buffer.slice(0, 100)
      expect(fetch).toHaveBeenLastCalledWith('https://example.com', {
        headers: new Headers({ Range: 'bytes=0-99' }),
      })
    })

    it('only reads the bytes the server sent from memory', async () => {
      global.fetch = vi.fn()
        .mockResolvedValueOnce({
          ok: true,
          status: 206,
          body: {},
          headers: new Map([['Content-Range', 'bytes 2000-2499/3000']]),
          arrayBuffer: () => Promise.resolve(bytes.buffer.slice(2000, 2500)),
        })
        .mockResolvedValueOnce({
          ok: true,
          status: 206,
          body: {},
          arrayBuffer: () => Promise.resolve(bytes.buffer.slice(2900, 3000)),
        })

      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', suffixRange: true })
      expect(new Uint8Array(await buffer.slice(2400, 2500))).toEqual(bytes.slice(2400, 2500))
      expect(fetch).toBeCalledTimes(1)

      await buffer.slice(2900, 3000)
      expect(fetch).toHaveBeenLastCalledWith('https://example.com', {
        headers: new Headers({ Range: 'bytes=2900-2999' }),
      })
    })

    it('uses the whole file if range requests are unsupported', async () => {
      global.fetch = vi.fn().mockResolvedValueOnce({
        ok: true,
        status: 200,
        body: {},
        arrayBuffer: () => Promise.resolve(bytes.buffer.slice(0)),
      })

      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', suffixRange: true })
      expect(buffer.byteLength).toBe(3000)
      expect(new Uint8Array(await buffer.slice(0, 10))).toEqual(bytes.slice(0, 10))
      expect(fetch).toBeCalledTimes(1)
    })

    it('falls back to HEAD for an empty file', async () => {
      global.fetch = vi.fn()
        .mockResolvedValueOnce({ ok: false, status: 416 })
        .mockResolvedValueOnce({ ok: true, headers: new Map([['Content-Length', '0']]) })

      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', suffixRange: true })
      expect(buffer.byteLength).toBe(0)
      expect(fetch).toHaveBeenLastCalledWith('https://example.com', { method: 'HEAD' })
    })

    it('is not used if byteLength is given', async () => {
      global.fetch = vi.fn()
      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 3000, suffixRange: true })
      expect(buffer.byteLength).toBe(3000)
      expect(fetch).not.toHaveBeenCalled()
    })

    it('throws an error if the request fails', async () => {
      global.fetch = vi.fn().mockResolvedValueOnce({ ok: false, status: 403 })
      await expect(asyncBufferFromUrl({ url: 'https://example.com', suffixRange: true }))
        .rejects.toThrow('fetch failed 403')
    })

    it('reads parquet metadata in one request', async () => {
      const file = fs.readFileSync('test/files/alpha.parquet')
      /**
       * @param {string | URL | Request} _url
       * @param {RequestInit} [init]
       * @returns {Promise<Response>}
       */
      function serve(_url, init) {
        const range = new Headers(init?.headers).get('Range') ?? ''
        const suffix = Number(range.match(/bytes=-(\d+)/)?.[1])
        const start = Math.max(0, file.length - suffix)
        return Promise.resolve(new Response(file.subarray(start), {
          status: 206,
          headers: { 'Content-Range': `bytes ${start}-${file.length - 1}/${file.length}` },
        }))
      }
      const fetch = vi.fn(serve)

      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', suffixRange: true, fetch })
      const metadata = await parquetMetadataAsync(buffer)
      expect(metadata.num_rows).toBe(676n)
      expect(fetch).toBeCalledTimes(1)
    })
  })

  describe('when a custom fetch function is provided', () => {
    it ('is used to get the byte length', async () => {
      const customFetch = vi.fn().mockResolvedValueOnce({
        ok: true,
        headers: new Map([['Content-Length', '2048']]),
      })

      const requestInit = { headers: { authorization: 'Bearer token' } }
      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', requestInit, fetch: customFetch })
      expect(buffer.byteLength).toBe(2048)
      expect(customFetch).toHaveBeenCalledWith('https://example.com', { ...requestInit, method: 'HEAD' })
    })
    it ('is used to fetch the slice', async () => {
      const mockArrayBuffer = new ArrayBuffer(35)
      let counter = 0
      function rateLimitedFetch() {
        counter++
        if (counter === 2) {
          return Promise.resolve({ ok: true, status: 206, body: {}, arrayBuffer: () => Promise.resolve(mockArrayBuffer) })
        }
        return Promise.resolve({ ok: false, status: 429 })
      }
      const customFetch = vi.fn().mockImplementation(async () => {
        while (true) {
          const result = await rateLimitedFetch()
          if (result.ok) {
            return result
          }
          await new Promise(resolve => setTimeout(resolve, 100)) // wait for 100ms before retrying
        }
      })
      const requestInit = { headers: { authorization: 'Bearer token' } }
      const buffer = await asyncBufferFromUrl({ url: 'https://example.com', byteLength: 1024, requestInit, fetch: customFetch })
      const result = await buffer.slice(50, 85)
      expect(result).toBe(mockArrayBuffer)
      expect(customFetch).toHaveBeenCalledWith('https://example.com', { headers: new Headers({ ...requestInit.headers, Range: 'bytes=50-84' }) })
    })
  })
})

describe('concat', () => {
  it('concatenates arrays in chunks', () => {
    const aaa = [1, 2, 3]
    const bbb = new Array(25000).fill(0)
    concat(aaa, bbb)
    expect(aaa.length).toBe(25003)
  })
})

describe('equals', () => {
  it('compares primitives with strict equality', () => {
    expect(equals(1, 1, true)).toBe(true)
    expect(equals(1, '1', true)).toBe(false)
    expect(equals(1, '1', false)).toBe(true)
  })

  it('compares Uint8Arrays', () => {
    expect(equals(new Uint8Array([1, 2]), new Uint8Array([1, 2]), true)).toBe(true)
    expect(equals(new Uint8Array([1]), new Uint8Array([2]), true)).toBe(false)
  })

  it('returns false for null/undefined comparisons', () => {
    expect(equals(null, {}, true)).toBe(false)
    expect(equals({}, null, true)).toBe(false)
  })

  it('compares arrays', () => {
    expect(equals([1, 2], [1, 2], true)).toBe(true)
    expect(equals([1, 2], [1, 3], true)).toBe(false)
    expect(equals([1], [1, 2], true)).toBe(false)
  })

  it('returns false for different primitive types', () => {
    expect(equals(1, 'a', true)).toBe(false)
  })

  it('compares objects', () => {
    expect(equals({ a: 1 }, { a: 1 }, true)).toBe(true)
    expect(equals({ a: 1 }, { a: 2 }, true)).toBe(false)
    expect(equals({ a: 1 }, { a: 1, b: 2 }, true)).toBe(false)
  })
})

describe('cachedAsyncBuffer', () => {
  it('caches whole file when small', async () => {
    let sliceCalls = 0
    const buffer = cachedAsyncBuffer({
      byteLength: 100,
      slice(start, end = 100) {
        sliceCalls++
        return new ArrayBuffer(end - start)
      },
    }, { minSize: 200 })

    await buffer.slice(0, 10)
    await buffer.slice(0, 10)
    expect(sliceCalls).toBe(1)
  })

  it('caches slices for large files', async () => {
    let sliceCalls = 0
    const buffer = cachedAsyncBuffer({
      byteLength: 1000,
      slice(start, end) {
        sliceCalls++
        return new ArrayBuffer((end ?? 1000) - start)
      },
    }, { minSize: 100 })

    await buffer.slice(0, 10)
    await buffer.slice(0, 10)
    await buffer.slice(10, 20)
    expect(sliceCalls).toBe(2)
  })

  it('handles suffix ranges and undefined end', async () => {
    const buffer = cachedAsyncBuffer({
      byteLength: 1000,
      slice() { return new ArrayBuffer(10) },
    }, { minSize: 100 })

    await buffer.slice(-10)
    await buffer.slice(100)
    expect(buffer.byteLength).toBe(1000)
  })
})

describe('flatten', () => {
  it('returns empty array for undefined', () => {
    expect(flatten(undefined)).toEqual([])
  })

  it('returns single chunk unwrapped', () => {
    expect(flatten([[1, 2, 3]])).toEqual([1, 2, 3])
  })

  it('flattens multiple chunks', () => {
    expect(flatten([[1, 2], [3, 4]])).toEqual([1, 2, 3, 4])
  })
})
