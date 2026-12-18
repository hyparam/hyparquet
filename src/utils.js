/**
 * @import {AsyncBuffer, Awaitable, DecodedArray} from '../src/types.js'
 */

import { defaultInitialFetchSize } from './metadata.js'

/**
 * Replace bigint, date, etc with legal JSON types.
 *
 * @param {any} obj object to convert
 * @returns {unknown} converted object
 */
export function toJson(obj) {
  if (obj === undefined) return null
  if (typeof obj === 'bigint') return Number(obj)
  if (Object.is(obj, -0)) return 0
  if (Array.isArray(obj)) return obj.map(toJson)
  if (obj instanceof Uint8Array) return Array.from(obj)
  if (obj instanceof Date) return obj.toISOString()
  if (obj instanceof Object) {
    /** @type {Record<string, unknown>} */
    const newObj = {}
    for (const key of Object.keys(obj)) {
      if (obj[key] === undefined) continue
      newObj[key] = toJson(obj[key])
    }
    return newObj
  }
  return obj
}

/**
 * Concatenate two arrays fast.
 *
 * @param {any[]} aaa
 * @param {DecodedArray} bbb
 */
export function concat(aaa, bbb) {
  const chunk = 10000
  for (let i = 0; i < bbb.length; i += chunk) {
    aaa.push(...bbb.slice(i, i + chunk))
  }
}

/**
 * Deep equality.
 *
 * @param {any} a
 * @param {any} b
 * @param {boolean} [strict]
 * @returns {boolean}
 */
export function equals(a, b, strict = true) {
  // eslint-disable-next-line eqeqeq
  if (strict ? a === b : a == b) return true
  if (!a || !b || typeof a !== 'object' || typeof b !== 'object') return false

  if (a instanceof Uint8Array && b instanceof Uint8Array) {
    if (a.length !== b.length) return false
    for (let i = 0; i < a.length; i++) {
      if (a[i] !== b[i]) return false
    }
    return true
  }
  if (a instanceof Date || b instanceof Date) {
    return a instanceof Date && b instanceof Date && a.getTime() === b.getTime()
  }
  if (Array.isArray(a) && Array.isArray(b)) {
    if (a.length !== b.length) return false
    for (let i = 0; i < a.length; i++) {
      if (!equals(a[i], b[i], strict)) return false
    }
    return true
  }

  const aKeys = Object.keys(a)
  if (aKeys.length !== Object.keys(b).length) return false
  for (const k of aKeys) {
    if (!equals(a[k], b[k], strict)) return false
  }
  return true
}

/**
 * Get the byte length using fetch with a ranged GET request.
 * Aborts the request if server returns 200 instead of 206.
 *
 * @param {string} url
 * @param {RequestInit} [requestInit] fetch options
 * @param {typeof globalThis.fetch} [fetchFn] fetch function to use
 * @returns {Promise<number>}
 */
async function byteLengthFromUrlUsingGet(url, requestInit = {}, fetchFn = globalThis.fetch) {
  const controller = new AbortController()
  const headers = new Headers(requestInit.headers)
  headers.set('Range', 'bytes=0-0')

  const res = await fetchFn(url, {
    ...requestInit,
    headers,
    signal: controller.signal,
  })

  if (!res.ok) throw new Error(`fetch with range failed ${res.status}`)

  // Server supports Range requests (206 Partial Content)
  if (res.status === 206) {
    const contentRange = res.headers.get('Content-Range')
    if (!contentRange) throw new Error('missing content-range header')

    // Parse "bytes 0-0/9446073" to get total length
    const match = contentRange.match(/bytes \d+-\d+\/(\d+)/)
    if (!match) throw new Error(`invalid content-range header: ${contentRange}`)

    return parseInt(match[1])
  }

  // Server ignored Range and returned 200 - get Content-Length and abort request
  if (res.status === 200) {
    const contentLength = res.headers.get('Content-Length')

    // Abort the request to stop any ongoing download
    controller.abort()

    if (contentLength) return parseInt(contentLength)
  }

  throw new Error('server does not support range requests and missing content-length')
}

/**
 * Get the byte length of a URL using a HEAD request.
 * If HEAD fails with 403 (e.g., with signed S3 URLs), falls back to a ranged GET request.
 * If HEAD succeeds but Content-Length is missing, falls back to GET with range.
 * If requestInit is provided, it will be passed to fetch.
 *
 * @param {string} url
 * @param {RequestInit} [requestInit] fetch options
 * @param {typeof globalThis.fetch} [customFetch] fetch function to use
 * @returns {Promise<number>}
 */
export async function byteLengthFromUrl(url, requestInit, customFetch) {
  const fetch = customFetch ?? globalThis.fetch
  const res = await fetch(url, { ...requestInit, method: 'HEAD' })

  // If HEAD request is forbidden (common with signed S3 URLs), try GET with range
  if (res.status === 403) {
    return byteLengthFromUrlUsingGet(url, requestInit, fetch)
  }

  if (!res.ok) throw new Error(`fetch head failed ${res.status}`)
  const length = res.headers.get('Content-Length')
  // If Content-Length is missing from HEAD, fallback to GET with range
  if (!length) {
    return byteLengthFromUrlUsingGet(url, requestInit, fetch)
  }
  return parseInt(length)
}

/**
 * Construct an AsyncBuffer for a URL.
 * If byteLength is not provided, will make a HEAD request to get the file size.
 * If suffixRange is set, will instead get the file size and the last bytes of
 * the file (where parquet metadata lives) in one suffix range request.
 * If fetch is provided, it will be used instead of the global fetch.
 * If requestInit is provided, it will be passed to fetch.
 *
 * @param {object} options
 * @param {string} options.url
 * @param {number} [options.byteLength]
 * @param {boolean} [options.suffixRange] use a suffix range request (bytes=-N) instead of HEAD.
 *   Cross-origin browser requests with a suffix range need a CORS preflight, so this is best
 *   for same-origin urls and node.js.
 * @param {typeof globalThis.fetch} [options.fetch] fetch function to use
 * @param {RequestInit} [options.requestInit]
 * @returns {Promise<AsyncBuffer>}
 */
export async function asyncBufferFromUrl({ url, byteLength, suffixRange, requestInit, fetch: customFetch }) {
  if (!url) throw new Error('missing url')
  const fetch = customFetch ?? globalThis.fetch
  const init = requestInit || {}

  /**
   * A promise for the whole buffer, if range requests are not supported.
   * @type {Promise<ArrayBuffer>|undefined}
   */
  let buffer = undefined
  /**
   * The last bytes of the file, from the suffix range request.
   * @type {ArrayBuffer|undefined}
   */
  let tail = undefined
  let tailStart = 0

  if (byteLength === undefined && suffixRange) {
    const headers = new Headers(init.headers)
    headers.set('Range', `bytes=-${defaultInitialFetchSize}`)
    const res = await fetch(url, { ...init, headers })
    const match = res.status === 206 && res.headers.get('Content-Range')?.match(/bytes (\d+)-\d+\/(\d+)/)
    if (match) {
      tailStart = Number(match[1])
      byteLength = Number(match[2])
      tail = await res.arrayBuffer()
    } else if (res.status === 200 && res.body) {
      // Endpoint does not support range requests and returned the whole object
      buffer = res.arrayBuffer()
      const { byteLength: fileLength } = await buffer
      byteLength = fileLength
    } else if (!res.ok && res.status !== 416) {
      // 416 for an empty file falls back to HEAD
      throw new Error(`fetch failed ${res.status}`)
    }
  }

  // byte length from HEAD request
  byteLength ??= await byteLengthFromUrl(url, requestInit, fetch)

  return {
    byteLength,
    async slice(start, end) {
      if (buffer) {
        return buffer.then(buffer => buffer.slice(start, end))
      }
      if (tail && start >= tailStart && (end ?? byteLength) <= tailStart + tail.byteLength) {
        return tail.slice(start - tailStart, end === undefined ? undefined : end - tailStart)
      }

      const headers = new Headers(init.headers)
      const endStr = end === undefined ? '' : end - 1
      headers.set('Range', `bytes=${start}-${endStr}`)

      const res = await fetch(url, { ...init, headers })
      if (!res.ok || !res.body) throw new Error(`fetch failed ${res.status}`)

      if (res.status === 200) {
        // Endpoint does not support range requests and returned the whole object
        buffer = res.arrayBuffer()
        return buffer.then(buffer => buffer.slice(start, end))
      } else if (res.status === 206) {
        // The endpoint supports range requests and sent us the requested range
        return res.arrayBuffer()
      } else {
        throw new Error(`fetch received unexpected status code ${res.status}`)
      }
    },
  }
}

/**
 * Construct an AsyncBuffer for a Blob, such as a File from a file input.
 *
 * @param {Blob} blob
 * @returns {AsyncBuffer}
 */
export function asyncBufferFromBlob(blob) {
  return {
    byteLength: blob.size,
    slice(start, end) {
      return blob.slice(start, end).arrayBuffer()
    },
  }
}

/**
 * Returns a cached layer on top of an AsyncBuffer. For caching slices of a file
 * that are read multiple times, possibly over a network.
 * Completed reads also serve any smaller range they cover.
 *
 * @param {AsyncBuffer} file file-like object to cache
 * @param {{ minSize?: number }} [options]
 * @returns {AsyncBuffer} cached file-like object
 */
export function cachedAsyncBuffer(file, { minSize = defaultInitialFetchSize } = {}) {
  const { byteLength } = file
  if (byteLength < minSize) {
    // Cache whole file if it's small
    const buffer = file.slice(0, byteLength)
    return {
      byteLength,
      async slice(start, end) {
        return (await buffer).slice(start, end)
      },
    }
  }
  /** @type {CachedRange[]} */
  const ranges = []
  /** @type {Map<string, Promise<ArrayBuffer>>} */
  const pending = new Map() // in-flight reads

  return {
    byteLength,
    /**
     * @param {number} start
     * @param {number} [end]
     * @returns {Awaitable<ArrayBuffer>}
     */
    slice(start, end) {
      if (start < 0 && end !== undefined) throw new Error(`invalid suffix range [${start}, ${end}]`)
      if (end !== undefined && start > end) throw new Error(`invalid empty range [${start}, ${end}]`)
      const offset = start < 0 ? Math.max(0, byteLength + start) : start
      const limit = end ?? byteLength

      const range = cachedRange(ranges, offset, limit)
      if (range) {
        if (range.start === offset && range.end === limit) return range.bytes
        return range.bytes.slice(offset - range.start, limit - range.start)
      }
      const key = `${offset},${limit}`
      const inflight = pending.get(key)
      if (inflight) return inflight
      // cache miss, read from file
      const buffer = file.slice(start, end)
      if ('then' in buffer) {
        pending.set(key, buffer)
        buffer.then(bytes => {
          cachedRange(ranges, offset, limit, bytes)
        }).finally(() => pending.delete(key)).catch(() => {})
      } else {
        cachedRange(ranges, offset, limit, buffer)
      }
      return buffer
    },
  }
}

/** @typedef {{start: number, end: number, bytes: ArrayBuffer}} CachedRange */

/**
 * Find a covering range or insert newly read bytes on a miss.
 * @param {CachedRange[]} ranges
 * @param {number} start
 * @param {number} end
 * @param {ArrayBuffer} [bytes]
 * @returns {CachedRange | undefined}
 */
function cachedRange(ranges, start, end, bytes) {
  // Check the last two ranges first for sequential reads after the footer.
  let lo = 0
  let i = ranges.length
  while (lo < i) {
    const mid = i >= ranges.length - 1 ? i - 1 : lo + i >>> 1
    if (ranges[mid].start <= start) lo = mid + 1
    else i = mid
  }
  const prev = ranges[i - 1]
  if (prev && prev.end >= end) return prev
  if (bytes) {
    // Remove contained ranges so both starts and ends stay sorted.
    if (prev?.start === start) i--
    let j = i
    while (j < ranges.length && ranges[j].end <= end) j++
    ranges.splice(i, j - i, { start, end, bytes })
  }
}

/**
 * Flatten a list of lists into a single list.
 *
 * @param {DecodedArray[]} [chunks]
 * @returns {DecodedArray}
 */
export function flatten(chunks) {
  if (!chunks) return []
  if (chunks.length === 1) return chunks[0]
  /** @type {any[]} */
  const output = []
  for (const chunk of chunks) {
    concat(output, chunk)
  }
  return output
}
