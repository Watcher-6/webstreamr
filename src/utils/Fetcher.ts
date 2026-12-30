/* istanbul ignore file */
import { Agent as HttpAgent } from 'node:http';
import { Agent as HttpsAgent } from 'node:https';
import { Mutex, Semaphore, SemaphoreInterface, withTimeout } from 'async-mutex';
import { AxiosError, AxiosInstance, AxiosRequestConfig, AxiosResponse, CanceledError } from 'axios';
import { Cacheable, CacheableMemory, Keyv } from 'cacheable';
import { HttpProxyAgent } from 'http-proxy-agent';
import { HttpsProxyAgent } from 'https-proxy-agent';
import { minimatch } from 'minimatch';
import { SocksProxyAgent } from 'socks-proxy-agent';
import { CookieJar } from 'tough-cookie';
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

interface CircuitEntry {
  openedAt: number;
  retryAfter: number;
  testInProgress: boolean;
}

interface LatencySample {
  ema: number;
  count: number;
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
  maxRetries?: number;
};

export class Fetcher {
  // Core timeouts
  private readonly DEFAULT_TIMEOUT = 8000;
  private readonly DEFAULT_QUEUE_LIMIT = 50;
  private readonly DEFAULT_QUEUE_TIMEOUT = 10000;
  private readonly DEFAULT_TIMEOUTS_COUNT_THROW = 10;
  private readonly TIMEOUT_CACHE_TTL = 60 * 60 * 1000; // 1h

  // Circuit breaker (env-configurable, defaults preserved)
  private readonly CIRCUIT_BREAKER_THRESHOLD = parseInt(envGet('CIRCUIT_BREAKER_THRESHOLD') ?? '') || 5;
  private readonly CIRCUIT_BREAKER_COOLDOWN = parseInt(envGet('CIRCUIT_BREAKER_COOLDOWN') ?? '') || 5 * 60 * 1000;

  // Adaptive timeout (per-host latency tracking)
  private readonly ADAPTIVE_TIMEOUT_MIN = 3000;
  private readonly ADAPTIVE_TIMEOUT_MAX = 15000;
  private readonly ADAPTIVE_TIMEOUT_MULTIPLIER = 2.5;
  private readonly ADAPTIVE_TIMEOUT_MIN_SAMPLES = 3;
  private readonly LATENCY_EMA_ALPHA = 0.2;

  // Retry
  private readonly DEFAULT_MAX_RETRIES = 1;
  private readonly RETRY_BASE_DELAY = 500;
  private readonly RETRY_MAX_DELAY = 3000;
  private readonly RETRY_JITTER = 500;

  // Other
  private readonly FLARESOLVERR_CACHE_TTL = 15 * 60 * 1000;
  private readonly DEFAULT_FLARESOLVERR_SESSION_IDLE_TIMEOUT = 2 * 60 * 1000;
  private readonly MAX_WAIT_RETRY_AFTER = 10000;
  private readonly SPEED_PROBE_BYTES = 1048576;
  private readonly SPEED_PROBE_TIMEOUT = 2000;
  private readonly GOT_SCRAPING_FAILURE_TTL = 60 * 60 * 1000;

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
  private readonly circuitBreakerMutex = new Mutex();
  private readonly circuitBreakerHosts = new Set<string>();
  private readonly latencyCache = new Cacheable({ primary: new Keyv({ store: new CacheableMemory({ lruSize: 1024 }) }) });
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
      circuitBreakerHosts: [...this.circuitBreakerHosts],
      failureCounts: this.failureCountCache,
      timeoutsCounts: this.timeoutsCountCache,
      latency: this.latencyCache,
    };
  }

  /**
   * Returns the current state of a single host's circuit breaker:
   * - 'closed'     : healthy, requests allowed
   * - 'open'       : quarantined, requests rejected
   * - 'half-open'  : cooldown elapsed, a test request is allowed
   * - 'testing'    : a test request is currently in progress
   */
  public async getCircuitStatus(host: string): Promise<'closed' | 'open' | 'half-open' | 'testing'> {
    const entry = await this.circuitBreakerOpenCache.get(host) as CircuitEntry | null;
    if (!entry) return 'closed';
    if (Date.now() < entry.retryAfter) return 'open';
    if (entry.testInProgress) return 'testing';
    return 'half-open';
  }

  /** Returns a map of every known host → its current circuit state. */
  public async getCircuitSummary(): Promise<Record<string, 'closed' | 'open' | 'half-open' | 'testing'>> {
    const result: Record<string, 'closed' | 'open' | 'half-open' | 'testing'> = {};
    for (const host of this.circuitBreakerHosts) {
      result[host] = await this.getCircuitStatus(host);
    }
    return result;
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

  // ---------------------------------------------------------------------------
  // Core fetch method with: half-open circuit breaker, retry, adaptive timeout
  // ---------------------------------------------------------------------------
  protected async fetchWithTimeout(ctx: Context, url: URL, requestConfig?: CustomRequestConfig, tryCount = 0): Promise<AxiosResponse> {
    // 1. Circuit breaker check (atomically transitions to half-open test if eligible)
    const circuitState = await this.checkCircuit(url);
    if (circuitState === 'open') {
      throw new TooManyTimeoutsError(url);
    }
    const isHalfOpenTest = circuitState === 'test';

    const proxyUrl = this.getProxyForUrl(ctx, url);
    let message = `Fetch ${requestConfig?.method ?? 'GET'} ${url}`;
    if (requestConfig?.headers && requestConfig?.headers['Referer']) {
      message += ' with referer ' + requestConfig?.headers['Referer'];
    }
    if (proxyUrl) {
      message += ' via proxy ' + proxyUrl;
    }
    this.logger.info(message, ctx);

    // 2. Rate limit cache check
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

    // 3. Timeout count check
    const timeouts = (await this.timeoutsCountCache.get(url.host)) ?? 0;
    if (!this.isFlareSolverrUrl(url) && timeouts >= (requestConfig?.timeoutsCountThrow ?? this.DEFAULT_TIMEOUTS_COUNT_THROW)) {
      throw new TooManyTimeoutsError(url);
    }

    // 4. Adaptive timeout
    const timeout = await this.getAdaptiveTimeout(url.host, requestConfig?.timeout ?? this.DEFAULT_TIMEOUT);

    // 5. Request with retry (network errors and 5xx only)
    const maxRetries = requestConfig?.maxRetries ?? this.DEFAULT_MAX_RETRIES;
    let response: AxiosResponse | undefined;
    let lastError: unknown;

    for (let attempt = 0; attempt <= maxRetries; attempt++) {
      try {
        const startTime = Date.now();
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
          timeout,
          transformResponse: [data => data],
          validateStatus: () => true,
        });

        // Track latency on every completed request (success or not, we got a response)
        await this.trackLatency(url.host, Date.now() - startTime);

        // Retry 5xx if attempts remain
        if (response.status >= 500 && response.status < 600 && attempt < maxRetries) {
          this.logger.info(`Retrying ${url.host} after ${response.status} (attempt ${attempt + 1}/${maxRetries})`, ctx);
          await this.sleep(this.computeBackoff(attempt));
          response = undefined;
          continue;
        }
        break;
      } catch (error) {
        lastError = error;
        if (attempt < maxRetries && this.isRetryableError(error)) {
          this.logger.info(`Retrying ${url.host} after network error (attempt ${attempt + 1}/${maxRetries}): ${error}`, ctx);
          await this.sleep(this.computeBackoff(attempt));
          continue;
        }
        break;
      }
    }

    // 6. All attempts failed with a network error
    if (!response) {
      await this.trackHttpStatus(ctx, url, 0);
      this.logger.info(`Got error ${lastError} for ${url}`, ctx);
      if (lastError instanceof AxiosError && lastError.code === 'ECONNABORTED') {
        await this.increaseTimeoutsCount(url);
        await this.recordFailure(url);
        throw new TimeoutError(url);
      }
      await this.recordFailure(url);
      throw lastError;
    }

    // 7. We got a response
    await this.trackHttpStatus(ctx, url, response.status);
    this.logger.info(`Got ${response.status} (${response.statusText}) for ${url}`, ctx);
    await this.decreaseTimeoutsCount(url);

    // 429: wait out short retry-after once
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
      if (isHalfOpenTest) {
        this.logger.info(`Circuit breaker CLOSED for ${url.host} (half-open test succeeded)`, ctx);
      }
      return response;
    }

    // 5xx (retries exhausted) and other non-success statuses count as failures
    if (response.status >= 500) {
      await this.recordFailure(url);
      if (isHalfOpenTest) {
        this.logger.warn(`Circuit breaker RE-OPENED for ${url.host} (half-open test failed with ${response.status})`, ctx);
      }
    }

    if (response.status === 404) {
      throw new NotFoundError();
    }

    if (response.headers['cf-mitigated'] === 'challenge' || triggeredCloudflareTurnstile) {
      const flareSolverrEndpoint = envGet('FLARESOLVERR_ENDPOINT');
      if (!flareSolverrEndpoint) {
        throw new BlockedError(url, BlockedReason.cloudflare_challenge, response.headers);
      }

      const method = (requestConfig?.method ?? 'GET').toUpperCase();
      const isPost = method === 'POST';
      if ((isPost && typeof requestConfig?.data !== 'string') || !['GET', 'HEAD', 'POST'].includes(method)) {
        throw new BlockedError(url, BlockedReason.cloudflare_challenge, response.headers);
      }
      const postData = isPost ? requestConfig?.data as string : undefined;
      const solutionCacheKey = isPost ? `POST ${url.href} ${postData}` : url.href;

      const cachedSolution = await this.flareSolverrCache.get(solutionCacheKey);
      if (cachedSolution) {
        response.status = (cachedSolution as FlareSolverrSolution).status;
        response.data = (cachedSolution as FlareSolverrSolution).response;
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
        const requestConfig2: CustomRequestConfig = {
          method: 'POST',
          data,
          headers: { 'Content-Type': 'application/json' },
          timeout: maxTimeout + 5000,
          queueTimeout: 60000 + maxTimeout,
        };
        try {
          return JSON.parse((await this.queuedFetch(ctx, new URL('/v1', flareSolverrEndpoint), requestConfig2)).data) as FlareSolverrResult;
        } finally {
          this.scheduleFlareSolverrSessionDestroy(ctx, flareSolverrEndpoint, session, sessionMutex);
        }
      });

      if (challengeResult.status === 'ok') {
        await this.flareSolverrCache.set(solutionCacheKey, challengeResult.solution, this.FLARESOLVERR_CACHE_TTL);
        response.status = challengeResult.solution.status;
        response.data = challengeResult.solution.response;
        return response;
      }

      throw new BlockedError(url, BlockedReason.cloudflare_challenge, response.headers);
    }

    throw new HttpError(url, response.status, response.headers);
  }

  // ---------------------------------------------------------------------------
  // Circuit breaker helpers
  // ---------------------------------------------------------------------------

  /**
   * Atomically checks the circuit state and, if eligible, transitions to
   * half-open test mode so that only one request becomes the probe.
   *
   * Returns:
   *  - 'closed' : no circuit entry, request allowed
   *  - 'open'   : quarantined, request must be rejected
   *  - 'test'   : this request becomes the half-open probe (only one at a time)
   */
  private async checkCircuit(url: URL): Promise<'closed' | 'open' | 'test'> {
    return await this.circuitBreakerMutex.runExclusive(async () => {
      const entry = await this.circuitBreakerOpenCache.get(url.host) as CircuitEntry | null;
      if (!entry) return 'closed';
      if (Date.now() < entry.retryAfter) return 'open';
      if (entry.testInProgress) return 'open'; // Someone else is testing
      // Cooldown elapsed and no test in progress → this request becomes the probe
      await this.circuitBreakerOpenCache.set(url.host, {
        ...entry,
        testInProgress: true,
      }, this.TIMEOUT_CACHE_TTL);
      return 'test';
    });
  }

  private async recordFailure(url: URL): Promise<void> {
    await this.failureCountMutex.runExclusive(async () => {
      const count = ((await this.failureCountCache.get(url.host)) ?? 0) + 1;
      await this.failureCountCache.set(url.host, count, this.TIMEOUT_CACHE_TTL);
      this.circuitBreakerHosts.add(url.host);

      const entry = await this.circuitBreakerOpenCache.get(url.host) as CircuitEntry | null;

      // Half-open test failed → re-open immediately for a full cooldown
      if (entry?.testInProgress) {
        await this.circuitBreakerOpenCache.set(url.host, {
          openedAt: Date.now(),
          retryAfter: Date.now() + this.CIRCUIT_BREAKER_COOLDOWN,
          testInProgress: false,
        }, this.TIMEOUT_CACHE_TTL);
        this.logger.warn(`Circuit breaker RE-OPENED for ${url.host} (half-open test failed)`);
        return;
      }

      // Normal threshold reached
      if (count >= this.CIRCUIT_BREAKER_THRESHOLD) {
        await this.circuitBreakerOpenCache.set(url.host, {
          openedAt: Date.now(),
          retryAfter: Date.now() + this.CIRCUIT_BREAKER_COOLDOWN,
          testInProgress: false,
        }, this.TIMEOUT_CACHE_TTL);
        this.logger.warn(`Circuit breaker OPENED for ${url.host} after ${count} failures`);
      }
    });
  }

  private async resetFailure(url: URL): Promise<void> {
    await this.circuitBreakerMutex.runExclusive(async () => {
      await this.failureCountCache.delete(url.host);
      await this.circuitBreakerOpenCache.delete(url.host);
    });
  }

  // ---------------------------------------------------------------------------
  // Adaptive timeout helpers
  // ---------------------------------------------------------------------------

  private async trackLatency(host: string, durationMs: number): Promise<void> {
    const raw = (await this.latencyCache.get(host)) as LatencySample | undefined;
    const ema = raw ? raw.ema * (1 - this.LATENCY_EMA_ALPHA) + durationMs * this.LATENCY_EMA_ALPHA : durationMs;
    const count = (raw?.count ?? 0) + 1;
    await this.latencyCache.set(host, { ema, count }, this.TIMEOUT_CACHE_TTL);
  }

  private async getAdaptiveTimeout(host: string, fallback: number): Promise<number> {
    const raw = (await this.latencyCache.get(host)) as LatencySample | undefined;
    if (!raw || raw.count < this.ADAPTIVE_TIMEOUT_MIN_SAMPLES) {
      return fallback;
    }
    const candidate = Math.round(raw.ema * this.ADAPTIVE_TIMEOUT_MULTIPLIER);
    return Math.max(this.ADAPTIVE_TIMEOUT_MIN, Math.min(this.ADAPTIVE_TIMEOUT_MAX, candidate));
  }

  // ---------------------------------------------------------------------------
  // Retry helpers
  // ---------------------------------------------------------------------------

  private isRetryableError(error: unknown): boolean {
    if (!(error instanceof AxiosError)) return false;
    const code = error.code;
    // Timeouts (ECONNABORTED) are deliberately NOT retried:
    // retrying them would double-count in the timeout cache and skew the
    // circuit breaker threshold. Only transient network errors are retried.
    return code === 'ECONNRESET' || code === 'ETIMEDOUT' || code === 'ENOTFOUND' || code === 'EAI_AGAIN';
  }

  private computeBackoff(attempt: number): number {
    const delay = Math.min(this.RETRY_BASE_DELAY * 2 ** attempt, this.RETRY_MAX_DELAY);
    return delay + Math.random() * this.RETRY_JITTER;
  }

  // ---------------------------------------------------------------------------
  // Queue / semaphore helpers
  // ---------------------------------------------------------------------------

  private async queuedFetch(ctx: Context, url: URL, requestConfig?: CustomRequestConfig): Promise<AxiosResponse> {
    const queueLimit = requestConfig?.queueLimit ?? this.DEFAULT_QUEUE_LIMIT;
    const queueTimeout = requestConfig?.queueTimeout ?? this.DEFAULT_QUEUE_TIMEOUT;
    const semaphore = this.getSemaphore(queueLimit, url.host);

    let release: SemaphoreInterface.Releaser;
    try {
      [, release] = await withTimeout(semaphore.acquire(), queueTimeout, new QueueIsFullError(url));
    } catch (error) {
      if (error instanceof QueueIsFullError) throw error;
      throw new QueueIsFullError(url);
    }

    try {
      return await this.fetchWithTimeout(ctx, url, requestConfig);
    } finally {
      release();
    }
  }

  private getSemaphore(queueLimit: number, host: string): SemaphoreInterface {
    const key = `${queueLimit}-${host}`;
    let semaphore = this.semaphores.get(key);
    if (!semaphore) {
      semaphore = new Semaphore(queueLimit);
      this.semaphores.set(key, semaphore);
    }
    return semaphore;
  }

  // ---------------------------------------------------------------------------
  // Misc helpers
  // ---------------------------------------------------------------------------

  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  private isFlareSolverrUrl(url: URL): boolean {
    const endpoint = envGet('FLARESOLVERR_ENDPOINT');
    if (!endpoint) return false;
    try {
      return new URL(endpoint).host === url.host;
    } catch {
      return false;
    }
  }

  private getProxyForUrl(ctx: Context, url: URL): URL | undefined {
    const config = envGet('PROXY_CONFIG');
    if (!config) return undefined;
    for (const entry of config.split(',')) {
      const trimmed = entry.trim();
      if (!trimmed) continue;
      const colonIdx = trimmed.indexOf(':');
      if (colonIdx === -1) continue;
      const pattern = trimmed.slice(0, colonIdx).trim();
      const proxy = trimmed.slice(colonIdx + 1).trim();
      if (!proxy) continue;
      if (pattern === '*' || minimatch(url.host, pattern)) {
        try {
          return new URL(proxy);
        } catch {
          return undefined;
        }
      }
    }
    return undefined;
  }

  private getProxyConfig(proxyUrl: URL): ProxyConfig {
    let config = this.proxyConfig.get(proxyUrl.href);
    if (!config) {
      if (proxyUrl.protocol.startsWith('socks')) {
        config = { httpAgent: new SocksProxyAgent(proxyUrl.href), httpsAgent: new SocksProxyAgent(proxyUrl.href) };
      } else {
        config = { httpAgent: new HttpProxyAgent(proxyUrl.href), httpsAgent: new HttpsProxyAgent(proxyUrl.href) };
      }
      this.proxyConfig.set(proxyUrl.href, config);
    }
    return config;
  }

  private async trackHttpStatus(ctx: Context, url: URL, status: number): Promise<void> {
    await this.httpStatusMutex.runExclusive(async () => {
      this.httpStatus.set(url.host, status);
    });
  }

  private async increaseTimeoutsCount(url: URL): Promise<void> {
    await this.timeoutsCountMutex.runExclusive(async () => {
      const count = ((await this.timeoutsCountCache.get(url.host)) ?? 0) + 1;
      await this.timeoutsCountCache.set(url.host, count, this.TIMEOUT_CACHE_TTL);
    });
  }

  private async decreaseTimeoutsCount(url: URL): Promise<void> {
    await this.timeoutsCountMutex.runExclusive(async () => {
      const count = (await this.timeoutsCountCache.get(url.host)) ?? 0;
      const newCount = Math.max(0, count - 1);
      await this.timeoutsCountCache.set(url.host, newCount, this.TIMEOUT_CACHE_TTL);
    });
  }

  private scheduleFlareSolverrSessionDestroy(ctx: Context, endpoint: URL, session: string, mutex: Mutex): void {
    clearTimeout(this.flareSolverrIdleTimers.get(session));
    const idleTimeout = parseInt(envGet('FLARESOLVERR_SESSION_IDLE_TIMEOUT') ?? '') || this.DEFAULT_FLARESOLVERR_SESSION_IDLE_TIMEOUT;
    const timer = setTimeout(async () => {
      await mutex.runExclusive(async () => {
        try {
          await this.queuedFetch(ctx, new URL('/v1', endpoint), {
            method: 'POST',
            data: { cmd: 'sessions.destroy', session },
            headers: { 'Content-Type': 'application/json' },
            timeout: 5000,
            queueLimit: 1,
          });
        } catch (error) {
          this.logger.warn(`Failed to destroy FlareSolverr session ${session}: ${error}`);
        } finally {
          this.flareSolverrIdleTimers.delete(session);
        }
      });
    }, idleTimeout);
    this.flareSolverrIdleTimers.set(session, timer);
  }
}
