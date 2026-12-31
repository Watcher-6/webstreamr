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
  private readonly DEFAULT_TIMEOUT = 8000;
  private readonly DEFAULT_QUEUE_LIMIT = 50;
  private readonly DEFAULT_QUEUE_TIMEOUT = 10000;
  private readonly DEFAULT_TIMEOUTS_COUNT_THROW = 10;
  private readonly TIMEOUT_CACHE_TTL = 60 * 60 * 1000;

  private readonly CIRCUIT_BREAKER_THRESHOLD = parseInt(envGet('CIRCUIT_BREAKER_THRESHOLD') ?? '') || 5;
  private readonly CIRCUIT_BREAKER_COOLDOWN = parseInt(envGet('CIRCUIT_BREAKER_COOLDOWN') ?? '') || 5 * 60 * 1000;

  private readonly ADAPTIVE_TIMEOUT_MIN = 3000;
  private readonly ADAPTIVE_TIMEOUT_MAX = 15000;
  private readonly ADAPTIVE_TIMEOUT_MULTIPLIER = 2.5;
  private readonly ADAPTIVE_TIMEOUT_MIN_SAMPLES = 3;
  private readonly LATENCY_EMA_ALPHA = 0.2;

  private readonly DEFAULT_MAX_RETRIES = 1;
  private readonly RETRY_BASE_DELAY = 500;
  private readonly RETRY_MAX_DELAY = 3000;
  private readonly RETRY_JITTER = 500;

  private readonly FLARESOLVERR_CACHE_TTL = 15 * 60 * 1000;
  private readonly DEFAULT_FLARESOLVERR_SESSION_IDLE_TIMEOUT = 2 * 60 * 1000;
  private readonly MAX_WAIT_RETRY_AFTER = 10000;
  private readonly SPEED_PROBE_BYTES = 1048576;
  private readonly SPEED_PROBE_TIMEOUT = 2000;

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
  private readonly flareSolverrCache = new Cacheable({ primary: new Keyv({ store: new CacheableMemory({ lruSize: 1024
