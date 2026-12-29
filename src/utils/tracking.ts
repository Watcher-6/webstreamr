import axios from 'axios';
import { ContentType } from 'stremio-addon-sdk';
import { Context } from '../types';
import { envGet, envGetAppName } from './env';
import { Fetcher } from './Fetcher';
import { getTmdbId, Id, ImdbId, TmdbId } from './id';
import { getTmdbNameAndYear } from './tmdb';

export type TrackingEvent = 'title-opened' | 'play-started';

const PLAY_PARAM = 'play';

// players request the same URL again when seeking or resuming, that is still the same playback
const REPEAT_WINDOW = 10800000; // 3h
const MAX_REMEMBERED = 10000;
const recentEvents = new Map<string, number>();

const isTrackingEnabled = (): boolean => !!envGet('TRACKING_EVENTS_URL') && !!envGet('TRACKING_WEBSITE_ID');

const isRepeated = (key: string): boolean => {
  const now = Date.now();
  if (now - (recentEvents.get(key) ?? -Infinity) < REPEAT_WINDOW) {
    return true;
  }

  recentEvents.delete(key);
  recentEvents.set(key, now);
  if (recentEvents.size > MAX_REMEMBERED) {
    recentEvents.delete(recentEvents.keys().next().value as string);
  }

  return false;
};

/** Marks a stream URL served by the add-on itself with the title, so a playback can be told apart from other requests. Other URLs are not touched. */
export const markPlayUrl = (ctx: Context, url: URL, type: ContentType, id: Id): URL => {
  const ownHosts = [ctx.hostUrl.host, new URL(envGet('HLS_PROXY_URL') ?? ctx.hostUrl).host];
  if (!isTrackingEnabled() || !ownHosts.includes(url.host) || !/^\/(hls|extract)\//.test(url.pathname)) {
    return url;
  }

  const markedUrl = new URL(url);
  markedUrl.searchParams.set(PLAY_PARAM, `${type}/${id}`);

  return markedUrl;
};

/**
 * Sends an event to an Umami compatible endpoint. Only the title is sent, never the IP or the config of the user.
 * Never throws, tracking must not affect streams.
 */
export const trackEvent = async (ctx: Context, fetcher: Fetcher, event: TrackingEvent, type: ContentType, id: Id): Promise<void> => {
  if (!isTrackingEnabled() || isRepeated(`${event}_${type}_${id}_${ctx.ip}`)) {
    return;
  }

  let name = `${id}`;
  try {
    const [title, year] = await getTmdbNameAndYear(ctx, fetcher, await getTmdbId(ctx, fetcher, id), 'en');
    name = id.season ? `${title} ${id.season}x${id.episode}` : `${title} (${year})`;
  } catch {
    // unknown to TMDB, the ID has to do
  }

  try {
    await axios.post(envGet('TRACKING_EVENTS_URL') as string, {
      type: 'event',
      payload: {
        website: envGet('TRACKING_WEBSITE_ID'),
        hostname: ctx.hostUrl.hostname,
        url: `/${event}/${type}/${id}`,
        title: name,
        name: event,
        data: { title: name, type, id: `${id}` },
      },
    }, {
      // Umami ignores requests which do not look like a browser
      headers: { 'User-Agent': `Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36 ${encodeURIComponent(envGetAppName())}` },
      timeout: 5000,
    });
  } catch {
    // the analytics server being down is no reason to fail
  }
};

/** Tracks a playback if the request was made with a URL from markPlayUrl. */
export const trackPlay = async (ctx: Context, fetcher: Fetcher, play: unknown): Promise<void> => {
  const match = typeof play === 'string' ? play.match(/^(movie|series)\/(?:(tt\d{1,10}(?::\d{1,4}:\d{1,5})?)|(\d{1,10}(?::\d{1,4}:\d{1,5})?))$/) : undefined;
  if (!match) {
    return;
  }

  const id = match[2] ? ImdbId.fromString(match[2]) : TmdbId.fromString(match[3] as string);

  await trackEvent(ctx, fetcher, 'play-started', match[1] as ContentType, id);
};
