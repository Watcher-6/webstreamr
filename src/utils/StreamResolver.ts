import { createHash } from 'node:crypto';
import { Mutex } from 'async-mutex';
import bytes from 'bytes';
import { Cacheable, CacheableMemory, Keyv } from 'cacheable';
import { ContentType, Stream } from 'stremio-addon-sdk';
import winston from 'winston';
import { logErrorAndReturnNiceString } from '../error';
import { ExtractorRegistry } from '../extractor';
import { Source } from '../source';
import { Context, CountryCode, Format, UrlResult } from '../types';
import { createKeyvSqlite } from './cache';
import { isResolutionExcluded, showErrors, showExternalUrls } from './config';
import { envGet, envGetAppName } from './env';
import { Id } from './id';
import { flagFromCountryCode } from './language';
import { getClosestResolution } from './resolution';
import { markPlayUrl } from './tracking';

interface ResolveResponse {
  streams: Stream[];
  ttl?: number;
}

const DEFAULT_STREAM_CACHE_TTL = 3600000; // 1h
const DEFAULT_PARTIAL_CACHE_TTL = 300000; // 5m

export class StreamResolver {
  private readonly logger: winston.Logger;
  private readonly extractorRegistry: ExtractorRegistry;
  private readonly responseCache: Cacheable;
  private readonly partialResponseCache: Cacheable;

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
    };
  }

  public async resolve(ctx: Context, sources: Source[], type: ContentType, id: Id): Promise<ResolveResponse> {
    const maxCacheTtl = this.determineMaxCacheTtl();
    if (maxCacheTtl === 0 || sources.length === 0) {
      return this.resolveUncached(ctx, sources, type, id);
    }

    const cacheKey = this.determineCacheKey(ctx, type, id);

    // 1. Cache complet (TTL long)
    const cached = await this.responseCache.getRaw(cacheKey);
    if (cached?.value && cached.expires) {
      const ttl = cached.expires - Date.now();
      /* istanbul ignore else */
      if (ttl > 0) {
        this.logger.info(`Got ${cached.value.length} streams from response cache`, ctx);
        return { streams: cached.value, ttl };
      }
    }

    // 2. Cache partiel (TTL court, sans TTL côté client)
    const partialCached = await this.partialResponseCache.getRaw(cacheKey);
    if (partialCached?.value && partialCached.expires) {
      const ttl = partialCached.expires - Date.now();
      if (ttl > 0) {
        this.logger.info(`Got ${partialCached.value.length} streams from partial response cache`, ctx);
        return { streams: partialCached.value }; // Pas de ttl → le client ne met pas en cache
      }
    }

    const response = await this.resolveUncached(ctx, sources, type, id);

    if (response.ttl) {
      // Réponse complète : cache long
      await this.responseCache.set(cacheKey, response.streams, Math.min(maxCacheTtl, response.ttl));
    } else {
      // Réponse partielle : cache court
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

  private async resolveUncached(ctx: Context, sources: Source[], type: ContentType, id: Id): Promise<ResolveResponse> {
    // ... (le corps de resolveUncached reste identique à l'original)
  }

  // ... (raceDeadline, etc. inchangés)
}
