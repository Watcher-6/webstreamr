/* istanbul ignore file */
import { Agent as HttpAgent } from 'node:http';
import { Agent as HttpsAgent } from 'node:https';
import { Mutex, Semaphore, SemaphoreInterface, withTimeout } from 'async-mutex';
import { AxiosError, AxiosHeaders, AxiosInstance, AxiosRequestConfig, AxiosResponse, CanceledError } from 'axios';
import { Cacheable, CacheableMemory, Keyv } from 'cacheable';
import { HttpProxyAgent } from 'http-proxy-agent';
import { HttpsProxyAgent } from 'https-proxy-agent';
import { minimatch } from 'minimatch';
import { SocksProxyAgent } from 'socks-proxy-agent';
import { Cookie, CookieJar } from 'tough-cookie';
import winston from 'winston';
import { BlockedError, HttpError, NotFoundError, QueueIsFullError, TimeoutError, TooManyRequestsError, TooManyTimeoutsError } from '../error';
import { BlockedReason, Context } from '../types';
import { cachedLookup } from './dns';
import { envGet, envGetAppId } from './env';

interface FlareSolverrSolution {
  url: string;
  status: number;
  cookies: { domain: string; expiry: number; httpOnly: boolean; name: string; path: string; sameSite: string; secure: boolean; value: string; }[];
  userAgent: string;
  headers: Record<string, string>;
  response: string;
}

interface FlareSolverrResult {
  status: string;
  message: string;
  solution: FlareSolverrSolution;
  startTimeStamp: number;
  endTimeStamp: number;
  version: string;
}

type ProxyConfig = Pick<AxiosRequestConfig, 'httpAgent' | 'httpsAgent'>;
type GotScraping = typeof import('got-scraping').gotScraping;

export type CustomRequestConfig = AxiosRequestConfig & {
  minCacheTtl?: number;
  noProxyHeaders?: boolean;
  queueLimit?: number;
  queueTimeout?: number;
  timeout?: number;
  timeoutsCountThrow?: number;
};

export class Fetcher {
  private readonly DEFAULT_TIMEOUT = 8000;
  private readonly DEFAULT_QUEUE_LIMIT = 50;
  private readonly DEFAULT_QUEUE_TIMEOUT = 10000;
  private readonly DEFAULT_TIMEOUTS_COUNT_THROW = 10;
  private readonly TIMEOUT_CACHE_TTL = 60 * 60 * 1000; // 1h
  private readonly CIRCUIT_BREAKER_THRESHOLD = 5;
  private readonly CIRCUIT_BREAKER_COOLDOWN = 5 * 60 * 1000; // 5m
  private readonly FLARESOLVERR_CACHE_TTL = 15 * 60 * 1000; // 15m
  private readonly DEFAULT_FLARESOLVERR_SESSION_IDLE_TIMEOUT = 2 * 60 * 1000; // 2m
  private readonly MAX_WAIT_RETRY_AFTER = 10000;
  private readonly SPEED_PROBE_BYTES = 1048576; // 1 MB
  private readonly SPEED_PROBE_TIMEOUT = 2000;
  private readonly GOT_SCRAPING_FAILURE_TTL = 60 * 60 * 1000; // 1h

  private readonly axios: AxiosInstance;
  private readonly logger: winston.Logger;
  private readonly proxyConfig = new Map<string, ProxyConfig>();
  private readonly rateLimitedCache = new Cacheable({ primary: new Keyv({ store: new CacheableMemory({ lruSize: 1024 }) }) });
  private readonly semaphores = new Map<string, SemaphoreInterface>();
  private readonly hostUserAgentMap = new Map<string, string>();
  private readonly cookieJar = new CookieJar();
  private readonly timeoutsCountCache = new Cacheable({ primary: new Keyv({ store: new CacheableMemory({ lruSize: 1024 }) }) });
  private readonly timeoutsCountMutex = new Mutex();
  private readonly failureCountCache = new Cacheable({ primary: new Keyv({ store: new CacheableMemory({ lruSize: 1024 }) }) });
  private readonly failureCountMutex = new Mutex();
  private readonly circuitBreakerOpenCache = new Cacheable({ primary: new Keyv({ store: new CacheableMemory({ lruSize: 1024 }) }) });
  private readonly httpStatus = new Map<string, number>();
  private readonly httpStatusMutex = new Mutex();
  private readonly flareSolverrCache = new Cacheable({ primary: new Keyv({ store: new CacheableMemory({ lruSize: 1024 }) }) });
  private readonly flareSolverrMutexes = new Map<string, Mutex>();
  private readonly flareSolverrIdleTimers = new Map<string, NodeJS.Timeout>();
  private gotScraping: Promise<GotScraping> | undefined;
  private readonly gotScrapingFailedHosts = new Cacheable({ primary: new Keyv({ store: new CacheableMemory({ lruSize: 1024 }) }) });
  private readonly gotScrapingBypassedHosts = new Set<string>();

  public constructor(axios: AxiosInstance, logger: winston.Logger) {
    this.axios = axios;
    this.logger = logger;
  }

  public stats() {
    return {
      httpStatus: Object.fromEntries(this.httpStatus),
      hostUserAgentMap: Object.fromEntries(this.hostUserAgentMap),
      cookieJar: this.cookieJar.toJSON(),
      gotScrapingBypassedHosts: [...this.gotScrapingBypassedHosts],
      circuitBreakerOpenHosts: this.circuitBreakerOpenCache,
      failureCounts: this.failureCountCache,
    };
  }

  public async fetch(ctx: Context, url: URL, requestConfig?: CustomRequestConfig): Promise<AxiosResponse> {
    return await this.queuedFetch(ctx, url, requestConfig);
  }

  public async text(ctx: Context, url: URL, requestConfig?: CustomRequestConfig): Promise<string> {
    return (await this.queuedFetch(ctx, url, requestConfig)).data;
  }

  public async textPost(ctx: Context, url: URL, data: string, requestConfig?: CustomRequestConfig): Promise<string> {
    return (await this.queuedFetch(ctx, url, { ...requestConfig, method: 'POST', data })).data;
  }

  public async isSlowDownload(ctx: Context, url: URL, requestConfig?: CustomRequestConfig): Promise<boolean> {
    try {
      await this.queuedFetch(ctx, url, {
        ...requestConfig,
        headers: { ...requestConfig?.headers, Range: `bytes=0-${this.SPEED_PROBE_BYTES - 1}` },
        maxContentLength: this.SPEED_PROBE_BYTES * 2,
        responseType: 'arraybuffer',
        signal: AbortSignal.timeout(this.SPEED_PROBE_TIMEOUT),
      });
    } catch (error) {
      return error instanceof CanceledError || error instanceof TimeoutError || error instanceof TooManyTimeoutsError;
    }
    return false;
  }

  public async head(ctx: Context, url: URL, requestConfig?: CustomRequestConfig): Promise<Record<string, string>> {
    return (await this.queuedFetch(ctx, url, { ...requestConfig, method: 'HEAD' })).headers;
  }

  public async getFinalRedirectUrl(ctx: Context, url: URL, requestConfig?: CustomRequestConfig, maxCount = 10, count?: number): Promise<URL> {
    const newRequestConfig = { ...requestConfig, method: 'HEAD', maxRedirects: 0 };
    if (count && maxCount && count >= maxCount) {
      return url;
    }
    const response = await this.queuedFetch(ctx, url, newRequestConfig);
    if (response.status >= 300 && response.status < 400) {
      const location = response.headers['location'];
      if (!location) {
        return url;
      }
      return await this.getFinalRedirectUrl(ctx, new URL(location, url.href), newRequestConfig, maxCount, (count ?? 0) + 1);
    }
    return url;
  }

  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  public async json(ctx: Context, url: URL, requestConfig?: CustomRequestConfig): Promise<any> {
    const jsonRequestConfig = { headers: { Accept: 'application/json,text/plain,*/*' }, ...requestConfig };
    const text = await this.text(ctx, url, jsonRequestConfig);
    try {
      return JSON.parse(text);
    } catch {
      throw new Error(`Invalid JSON response from ${url.href}`);
    }
  }

  protected async fetchWithTimeout(ctx: Context, url: URL, requestConfig?: CustomRequestConfig, tryCount = 0): Promise<AxiosResponse> {
    // Circuit breaker check
    if (await this.isCircuitOpen(url)) {
      throw new TooManyTimeoutsError(url);
    }

    const proxyUrl = this.getProxyForUrl(ctx, url);
    let message = `Fetch ${requestConfig?.method ?? 'GET'} ${url}`;
    if (requestConfig?.headers && requestConfig?.headers['Referer']) {
      message += ' with referer ' + requestConfig?.headers['Referer'];
    }
    if (proxyUrl) {
      message += ' via proxy ' + proxyUrl;
    }
    this.logger.info(message, ctx);

    const isRateLimitedRaw = await this.rateLimitedCache.getRaw(url.host);
    if (isRateLimitedRaw && isRateLimitedRaw.value && isRateLimitedRaw.expires) {
      const ttl = isRateLimitedRaw.expires - Date.now();
      if (ttl <= this.MAX_WAIT_RETRY_AFTER && tryCount < 1) {
        this.logger.info(`Wait out rate limit for ${url}`, ctx);
        await this.sleep(ttl);
        return await this.fetchWithTimeout(ctx, url, { ...requestConfig, queueLimit: 1 }, ++tryCount);
      }
      throw new TooManyRequestsError(url, (isRateLimitedRaw.expires as number - Date.now()) / 1000);
    }

    const timeouts = (await this.timeoutsCountCache.get(url.host)) ?? 0;
    if (!this.isFlareSolverrUrl(url) && timeouts >= (requestConfig?.timeoutsCountThrow ?? this.DEFAULT_TIMEOUTS_COUNT_THROW)) {
      throw new TooManyTimeoutsError(url);
    }

    let response: AxiosResponse;
    try {
      const finalUrl = new URL(url.href);
      finalUrl.username = '';
      finalUrl.password = '';
      const cookieString = this.cookieJar.getCookieStringSync(url.href);
      const forwardedProto = url.protocol.slice(0, -1);
      response = await this.axios.request({
        ...requestConfig,
        headers: {
          'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
          'Accept-Language': 'en',
          ...(url.username && { Authorization: 'Basic ' + Buffer.from(`${url.username}:${url.password}`).toString('base64') }),
          'Priority': 'u=0',
          'User-Agent': this.hostUserAgentMap.get(url.host) ?? 'Mozilla',
          ...(cookieString && { Cookie: cookieString }),
          ...(ctx.ip && !requestConfig?.noProxyHeaders && {
            'Forwarded': `by=unknown;for=${ctx.ip};host=${url.host};proto=${forwardedProto}`,
            'X-Forwarded-For': ctx.ip,
            'X-Forwarded-Host': url.host,
            'X-Forwarded-Proto': forwardedProto,
            'X-Real-IP': ctx.ip,
          }),
          ...requestConfig?.headers,
        },
        ...(proxyUrl && this.getProxyConfig(proxyUrl)),
        ...(!proxyUrl && { httpAgent: new HttpAgent({ lookup: cachedLookup }), httpsAgent: new HttpsAgent({ lookup: cachedLookup, rejectUnauthorized: false }) }),
        url: finalUrl.href,
        timeout: requestConfig?.timeout ?? this.DEFAULT_TIMEOUT,
        transformResponse: [data => data],
        validateStatus: () => true,
      });
    } catch (error) {
      await this.trackHttpStatus(ctx, url, 0);
      this.logger.info(`Got error ${error} for ${url}`, ctx);
      if (error instanceof AxiosError && error.code === 'ECONNABORTED') {
        await this.increaseTimeoutsCount(url);
        await this.recordFailure(url);
        throw new TimeoutError(url);
      }
      await this.recordFailure(url);
      throw error;
    }

    await this.trackHttpStatus(ctx, url, response.status);
    this.logger.info(`Got ${response.status} (${response.statusText}) for ${url}`, ctx);
    await this.decreaseTimeoutsCount(url);

    if (response.status === 429) {
      const retryAfter = parseInt(`${response.headers['retry-after']}`) * 1000;
      if (retryAfter <= this.MAX_WAIT_RETRY_AFTER && tryCount < 1) {
        this.logger.info(`Wait out rate limit for ${url.host}`, ctx);
        await this.sleep(retryAfter);
        return await this.fetchWithTimeout(ctx, url, { ...requestConfig, queueLimit: 1 }, ++tryCount);
      }
    }

    const triggeredCloudflareTurnstile = 'cf-turnstile' in response.headers;
    if (response.status && response.status >= 200 && response.status <= 399 && !triggeredCloudflareTurnstile) {
      await this.resetFailure(url);
      return response;
    }

    // Treat 5xx as failures for the circuit breaker
    if (response.status >= 500) {
      await this.recordFailure(url);
    }

    if (response.status === 404) {
      throw new NotFoundError();
    }

    if (response.headers['cf-mitigated'] === 'challenge' || triggeredCloudflareTurnstile) {
      const flareSolverrEndpoint = envGet('FLARESOLVERR_ENDPOINT');
      if (!flareSolverrEndpoint) {
        throw new BlockedError(url, BlockedReason.cloudflare_challenge, response.headers);
      }
      // ... (FlareSolverr logic inchangée)
      const method = (requestConfig?.method ?? 'GET').toUpperCase();
      const isPost = method === 'POST';
      if ((isPost && typeof requestConfig?.data !== 'string') || !['GET', 'HEAD', 'POST'].includes(method)) {
        throw new BlockedError(url, BlockedReason.cloudflare_challenge, response.headers);
      }
      const postData = isPost ? requestConfig?.data as string : undefined;
      const solutionCacheKey = isPost ? `POST ${url.href} ${postData}` : url.href;
      const cachedSolution = await this.flareSolverrCache.get(solutionCacheKey);
      if (cachedSolution) {
        response.status = cachedSolution.status;
        response.data = cachedSolution.response;
        return response;
      }
      const session = `${envGetAppId()}_${url.host}`;
      let mutex = this.flareSolverrMutexes.get(session);
      if (!mutex) {
        mutex = new Mutex();
        this.flareSolverrMutexes.set(session, mutex);
      }
      const sessionMutex = mutex;
      const challengeResult = await sessionMutex.runExclusive(async () => {
        clearTimeout(this.flareSolverrIdleTimers.get(session));
        this.logger.info(`Query FlareSolverr for ${url.href}`, ctx);
        const maxTimeout = parseInt(envGet('FLARESOLVERR_TIMEOUT') ?? '') || 15000;
        const data = {
          cmd: isPost ? 'request.post' : 'request.get',
          url: url.href,
          ...(isPost && { postData }),
          session,
          session_ttl_minutes: 60,
          maxTimeout,
          disableMedia: true,
          ...(proxyUrl && { proxy: { url: proxyUrl.href } }),
        };
        const requestConfig: CustomRequestConfig = {
          method: 'POST',
          data,
          headers: { 'Content-Type': 'application/json' },
          timeout: maxTimeout + 5000,
          queueTimeout: 60000 + maxTimeout,
        };
        try {
          return JSON.parse((await this.queuedFetch(ctx, new URL('/v1', flareSolverrEndpoint), requestConfig)).data) as FlareSolverrResult;
        } finally {
          this.scheduleFlareSolverrSessionDestroy(ctx, flareSolverrEndpoint, session, sessionMutex);
        }
      });

      if (challengeResult.status === 'ok') {
        await this.flareSolverrCache.set(solutionCacheKey, {
          status: challengeResult.solution.status,
          response: challengeResult.solution.response,
        }, this.FLARESOLVERR_CACHE_TTL);
        response.status = challengeResult.solution.status;
        response.data = challengeResult.solution.response;
        return response;
      }

      throw new BlockedError(url, BlockedReason.cloudflare_challenge, response.headers);
    }

    throw new HttpError(url, response.status, response.headers);
  }

  // ... (autres méthodes inchangées : scheduleFlareSolverrSessionDestroy, getSemaphore, queuedFetch, etc.)

  private async isCircuitOpen(url: URL): Promise<boolean> {
    const openRaw = await this.circuitBreakerOpenCache.getRaw(url.host);
    if (openRaw && openRaw.expires && openRaw.expires > Date.now()) {
      return true;
    }
    return false;
  }

  private async recordFailure(url: URL): Promise<void> {
    await this.failureCountMutex.runExclusive(async () => {
      const count = (await this.failureCountCache.get(url.host)) ?? 0;
      const newCount = count + 1;
      await this.failureCountCache.set(url.host, newCount, this.TIMEOUT_CACHE_TTL);
      if (newCount >= this.CIRCUIT_BREAKER_THRESHOLD) {
        await this.circuitBreakerOpenCache.set(url.host, true, this.CIRCUIT_BREAKER_COOLDOWN);
        this.logger.warn(`Circuit breaker opened for host ${url.host} after ${newCount} failures`, undefined);
      }
    });
  }

  private async resetFailure(url: URL): Promise<void> {
    await this.failureCountMutex.runExclusive(async () => {
      await this.failureCountCache.delete(url.host);
      await this.circuitBreakerOpenCache.delete(url.host);
    });
  }

  private async increaseTimeoutsCount(url: URL): Promise<void> {
    await this.timeoutsCountMutex.runExclusive(async () => {
      const count = (await this.timeoutsCountCache.get(url.host)) ?? 0;
      const newCount = count + 1;
      await this.timeoutsCountCache.set(url.host, newCount, this.TIMEOUT_CACHE_TTL);
    });
  }

  private async decreaseTimeoutsCount(url: URL): Promise<void> {
    await this.timeoutsCountMutex.runExclusive(async () => {
      const count = (await this.timeoutsCountCache.get(url.host)) ?? 0;
      const newCount = Math.max(0, count - 1);
      await this.timeoutsCountCache.set(url.host, newCount, this.TIMEOUT_CACHE_TTL);
    });
  }

  // ... (le reste du fichier est identique à l'original)
}
