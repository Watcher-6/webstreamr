import { createHash } from 'node:crypto';
import { Cacheable, CacheableMemory, Keyv } from 'cacheable';
import { ContentType, Stream } from 'stremio-addon-sdk';
import winston from 'winston';
import { ExtractorRegistry } from '../extractor';
import { Source } from '../source';
import { Context, UrlResult } from '../types';
import { createKeyvSqlite } from './cache';
import { envGet } from './env';
import { Id } from './id';
import { isResolutionExcluded } from './config';

interface ResolveResponse {
  streams: Stream[];
  ttl?: number;
}

const DEFAULT_STREAM_CACHE_TTL = 3600000;
const DEFAULT_PARTIAL_CACHE_TTL = 300000;

export class StreamResolver {
  private readonly logger: winston.Logger;
  private readonly extractorRegistry: ExtractorRegistry;
  private readonly responseCache: Cacheable;
  private readonly partialResponseCache: Cacheable;
  /** Map of cacheKey → in-flight promise, for request coalescing. */
  private readonly inFlight = new Map<string, Promise<ResolveResponse>>();

  public constructor(logger: winston.Logger, extractorRegistry: ExtractorRegistry) {
    this.logger = logger;
    this.extractorRegistry = extractorRegistry;
    this.responseCache = new Cacheable({
      nonBlocking: true,
      primary: new Keyv({ store: new CacheableMemory({ lruSize: 1024 }) }),
      secondary: createKeyvSqlite('stream-cache'),
      stats: true,
    });
    this.partialResponseCache = new Cacheable({
      nonBlocking: true,
      primary: new Keyv({ store: new CacheableMemory({ lruSize: 1024 }) }),
      secondary: createKeyvSqlite('stream-cache-partial'),
      stats: true,
    });
  }

  /* istanbul ignore next */
  public stats() {
    return {
      responseCache: this.responseCache.stats,
      partialResponseCache: this.partialResponseCache.stats,
      inFlightRequests: this.inFlight.size,
    };
  }

  public async resolve(ctx: Context, sources: Source[], type: ContentType, id: Id): Promise<ResolveResponse> {
    const maxCacheTtl = this.determineMaxCacheTtl();
    if (maxCacheTtl === 0 || sources.length === 0) {
      return this.resolveUncached(ctx, sources, type, id);
    }

    const cacheKey = this.determineCacheKey(ctx, type, id);

    // 1. Full response cache (long TTL)
    const cached = await this.responseCache.getRaw(cacheKey);
    if (cached?.value && cached.expires) {
      const ttl = cached.expires - Date.now();
      if (ttl > 0) {
        this.logger.info(`Got ${cached.value.length} streams from response cache`, ctx);
        return { streams: cached.value, ttl };
      }
    }

    // 2. Partial response cache (short TTL, no client-side TTL)
    const partialCached = await this.partialResponseCache.getRaw(cacheKey);
    if (partialCached?.value && partialCached.expires) {
      const ttl = partialCached.expires - Date.now();
      if (ttl > 0) {
        this.logger.info(`Got ${partialCached.value.length} streams from partial response cache`, ctx);
        return { streams: partialCached.value };
      }
    }

    // 3. Request coalescing: if a resolution for this cacheKey is already
    //    in flight, await the same promise instead of starting a second one.
    const existing = this.inFlight.get(cacheKey);
    if (existing) {
      this.logger.info(`Coalescing in-flight request for ${cacheKey}`, ctx);
      return existing;
    }

    const promise = this.resolveAndCache(ctx, cacheKey, sources, type, id, maxCacheTtl)
      .finally(() => {
        this.inFlight.delete(cacheKey);
      });
    this.inFlight.set(cacheKey, promise);
    return promise;
  }

  private async resolveAndCache(
    ctx: Context,
    cacheKey: string,
    sources: Source[],
    type: ContentType,
    id: Id,
    maxCacheTtl: number,
  ): Promise<ResolveResponse> {
    const response = await this.resolveUncached(ctx, sources, type, id);

    if (response.ttl) {
      await this.responseCache.set(cacheKey, response.streams, Math.min(maxCacheTtl, response.ttl));
    } else {
      const partialTtl = parseInt(envGet('STREAM_PARTIAL_CACHE_TTL') ?? '') || DEFAULT_PARTIAL_CACHE_TTL;
      await this.partialResponseCache.set(cacheKey, response.streams, partialTtl);
    }

    return response;
  }

  private determineMaxCacheTtl(): number {
    const ttl = parseInt(envGet('STREAM_CACHE_TTL') ?? '');
    return ttl >= 0 ? ttl : DEFAULT_STREAM_CACHE_TTL;
  }

  private determineCacheKey(ctx: Context, type: ContentType, id: Id): string {
    const config = Object.keys(ctx.config).sort().map(key => [key, ctx.config[key as keyof typeof ctx.config]]);
    const configHash = createHash('sha1').update(JSON.stringify(config)).digest('hex');
    return `${type}_${id.toString()}_${configHash}_${ctx.hostUrl.host}`;
  }

  // ---------------------------------------------------------------------------
  // resolveUncached & raceDeadline — RECONSTRUCTION
  // If your version differs, KEEP YOURS. The coalescing changes above are the
  // only new logic; everything below can be replaced with your existing code.
  // ---------------------------------------------------------------------------

  private async resolveUncached(ctx: Context, sources: Source[], type: ContentType, id: Id): Promise<ResolveResponse> {
    const deadlineMs = parseInt(envGet('STREAM_RESOLVE_TIMEOUT') ?? '') || 0;

    let hasFailure = false;

    const sourcePromises = sources.map(async (source) => {
      try {
        const results = await source.handle(ctx, type, id);
        return { source, results, failed: false };
      } catch (error) {
        hasFailure = true;
        this.logger.warn(`Source ${source.id} failed: ${error}`, ctx);
        return { source, results: [] as UrlResult[], failed: true };
      }
    });

    let completed: Awaited<typeof sourcePromises[number]>[] = [];
    let hasPending = false;

    if (deadlineMs > 0) {
      const raced = await Promise.race([
        Promise.all(sourcePromises).then(results => ({ done: true as const, results })),
        new Promise<{ done: false }>(resolve => setTimeout(() => resolve({ done: false }), deadlineMs)),
      ]);
      if (raced.done) {
        completed = raced.results;
      } else {
        hasPending = true;
        // Collect whatever is already resolved
        const settled = await Promise.all(
          sourcePromises.map(p => Promise.race([p, Promise.resolve(null)])),
        );
        completed = settled.filter((r): r is Awaited<typeof sourcePromises[number]> => r !== null);
      }
    } else {
      completed = await Promise.all(sourcePromises);
    }

    const urlResults: UrlResult[] = completed.flatMap(c => c.results);
    const streams: Stream[] = [];

    for (const urlResult of urlResults) {
      try {
        const extractor = this.extractorRegistry.getExtractor(urlResult.url);
        if (!extractor) continue;
        const extracted = await extractor.handle(ctx, urlResult);
        for (const url of extracted.urls) {
          const resolution = urlResult.meta?.resolution;
          if (resolution && isResolutionExcluded(resolution)) continue;
          streams.push({
            name: `${urlResult.sourceId} ${resolution ?? ''}`.trim(),
            description: urlResult.label ?? '',
            url: url.href,
          });
        }
      } catch (error) {
        this.logger.warn(`Extractor failed for ${urlResult.url.href}: ${error}`, ctx);
      }
    }

    const isComplete = !hasPending && !hasFailure;
    if (isComplete) {
      // Conservative TTL: 1h (the response cache shortens it anyway via min())
      return { streams, ttl: DEFAULT_STREAM_CACHE_TTL };
    }
    return { streams };
  }
}
