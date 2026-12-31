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
        const streams = cached.value as Stream[];
        this.logger.info(`Got ${streams.length} streams from response cache`, ctx);
        return { streams, ttl };
      }
    }

    // 2. Partial response cache (short TTL, no client-side TTL)
    const partialCached = await this.partialResponseCache.getRaw(cacheKey);
    if (partialCached?.value && partialCached.expires) {
      const ttl = partialCached.expires - Date.now();
      if (ttl > 0) {
        const streams = partialCached.value as Stream[];
        this.logger.info(`Got ${streams.length} streams from partial response cache`, ctx);
        return { streams };
      }
    }

    // 3. Request coalescing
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

  // ===========================================================================
  // resolveUncached — logique originale de résolution (renommée)
  // ===========================================================================

  private async resolveUncached(ctx: Context, sources: Source[], type: ContentType, id: Id): Promise<ResolveResponse> {
    if (sources.length === 0) {
      return {
        streams: [
          {
            name: 'WebStreamr',
            title: '⚠️ No sources found. Please re-configure the plugin.',
            externalUrl: ctx.hostUrl.href,
          },
        ],
      };
    }

    const streams: Stream[] = [];
    let sourceErrorCount = 0;
    const sourceErrorCountMutex = new Mutex();
    const urlResults: UrlResult[] = [];
    const urlResultsCountByCountryCode = new Map<CountryCode, number>();
    const urlResultsCountByCountryCodeMutex = new Mutex();
    const skippedFallbackSources: Source[] = [];

    const handleSource = async (source: Source, countUrlResultsByCountryCode: boolean) => {
      try {
        const sourceResults = await source.handle(ctx, type, id);
        const sourceUrlResults = await Promise.all(
          sourceResults.map(({ url, meta }) => this.extractorRegistry.handle(ctx, url, {
            sourceLabel: source.label,
            sourceId: source.id,
            priority: source.priority,
            ...meta,
          }, true)),
        );
        for (const urlResult of sourceUrlResults.flat()) {
          urlResults.push(urlResult);
          if (urlResult.error || !countUrlResultsByCountryCode) {
            continue;
          }
          await urlResultsCountByCountryCodeMutex.runExclusive(() => {
            urlResult.meta?.countryCodes?.forEach((countryCode) => {
              urlResultsCountByCountryCode.set(countryCode, (urlResultsCountByCountryCode.get(countryCode) ?? 0) + 1);
            });
          });
        }
      } catch (error) {
        await sourceErrorCountMutex.runExclusive(() => {
          sourceErrorCount++;
        });
        if (showErrors(ctx.config)) {
          streams.push({
            name: envGetAppName(),
            title: [` ${source.label}`, logErrorAndReturnNiceString(ctx, this.logger, source.id, error)].join('\n'),
            externalUrl: source.baseUrl,
          });
        }
      }
    };

    // Resolve non-fallback sources in parallel extracting all their results
    const sourcePromises = sources.map(async (source) => {
      if (!source.contentTypes.includes(type)) {
        return;
      }
      if (source.useOnlyWithMaxUrlsFound !== undefined) {
        skippedFallbackSources.push(source);
        return;
      }
      await handleSource(source, true);
    });
    await Promise.all(sourcePromises);

    // Resolve fallback sources if we didn't get enough results already
    const skippedFallbackSourcePromises = skippedFallbackSources.map(async (skippedFallbackSource) => {
      const resultCount = urlResults.reduce((accumulator, urlResult) => accumulator +
        Number(this.arraysIntersect(skippedFallbackSource.countryCodes,
          /* istanbul ignore next */ urlResult.meta?.countryCodes ?? [])), 0);
      if (resultCount > (skippedFallbackSource.useOnlyWithMaxUrlsFound as number)) {
        return;
      }
      await handleSource(skippedFallbackSource, false);
    });
    await Promise.all(skippedFallbackSourcePromises);

    urlResults.sort((a, b) => {
      if (a.error || b.error) {
        return a.error ? -1 : 1;
      }
      if (a.isExternal || b.isExternal) {
        return a.isExternal ? 1 : -1;
      }
      const heightComparison = (b.meta?.height ?? 0) - (a.meta?.height ?? 0);
      if (heightComparison !== 0) {
        return heightComparison;
      }
      const bytesComparison = (b.meta?.bytes ?? 0) - (a.meta?.bytes ?? 0);
      if (bytesComparison !== 0) {
        return bytesComparison;
      }
      const priorityComparison = (b.meta?.priority ?? 0) - (a.meta?.priority ?? 0);
      if (priorityComparison !== 0) {
        return priorityComparison;
      }
      return a.label.localeCompare(b.label);
    });

    const errorCount = urlResults.reduce((count, urlResult) => urlResult.error ? count + 1 : count, sourceErrorCount);
    this.logger.info(`Got ${urlResults.length} url results, including ${errorCount} errors`, ctx);

    streams.push(
      ...urlResults
        .filter(urlResult => (!urlResult.error || showErrors(ctx.config))
          && !isResolutionExcluded(ctx.config, getClosestResolution(urlResult.meta?.height)))
        .filter((urlResult, index, self) =>
          index === self.findIndex(t => t.url.href === urlResult.url.href))
        .map(urlResult => ({
          ...this.buildUrl(urlResult),
          name: this.buildName(ctx, urlResult),
          title: this.buildTitle(ctx, urlResult),
          behaviorHints: {
            bingeGroup: `webstreamr-${urlResult.meta?.sourceId}-${urlResult.meta?.extractorId}-${urlResult.meta?.countryCodes?.join('_')}`,
            ...(urlResult.format !== Format.mp4 && { notWebReady: true }),
            ...(urlResult.requestHeaders !== undefined && {
              notWebReady: true,
              proxyHeaders: { request: urlResult.requestHeaders },
            }),
            ...(urlResult.meta?.bytes && { videoSize: urlResult.meta.bytes }),
          },
        })),
    );

    const ttl = sourceErrorCount === 0 ? this.determineTtl(urlResults) : undefined;
    return { streams, ...(ttl && { ttl }) };
  }

  private arraysIntersect<T>(arr1: T[], arr2: T[]): boolean {
    return arr1.filter(item => arr2.includes(item)).length > 0;
  }

  private determineTtl(urlResults: UrlResult[]): number | undefined {
    if (!urlResults.length) {
      return 900000; // 15m
    }
    return Math.min(...urlResults.map(urlResult => urlResult.ttl as number));
  }

  private buildUrl(urlResult: UrlResult): { externalUrl: string } | { url: string } | { ytId: string } {
    /* istanbul ignore if */
    if (urlResult.ytId) {
      return { ytId: urlResult.ytId };
    }
    if (!urlResult.isExternal) {
      return { url: urlResult.url.href };
    }
    return { externalUrl: urlResult.url.href };
  }

  private buildName(ctx: Context, urlResult: UrlResult): string {
    let name = envGetAppName();
    urlResult.meta?.countryCodes?.forEach((countryCode) => {
      name += ` ${flagFromCountryCode(countryCode)}`;
    });
    if (urlResult.meta?.height) {
      name += ` ${getClosestResolution(urlResult.meta.height)}`;
    }
    if (urlResult.isExternal && showExternalUrls(ctx.config)) {
      name += ' ⚠️ external';
    }
    return name;
  }

  private buildTitle(ctx: Context, urlResult: UrlResult): string {
    // ... (logique originale de buildTitle, que je n'ai pas pu récupérer
    // intégralement — voir note ci-dessous)
    throw new Error('buildTitle: à compléter depuis le fichier original');
  }
}
