import axios from 'axios';
import { createTestContext } from '../test';
import { FetcherMock } from './FetcherMock';
import { ImdbId, TmdbId } from './id';
import { markPlayUrl, trackEvent, trackPlay } from './tracking';

const fetcher = new FetcherMock(`${__dirname}/__fixtures__/tracking`);
const ctx = createTestContext();

describe('tracking', () => {
  let post: jest.SpyInstance;

  beforeEach(() => {
    process.env['TRACKING_EVENTS_URL'] = 'https://analytics.example.com/api/send';
    process.env['TRACKING_WEBSITE_ID'] = 'some-id';
    post = jest.spyOn(axios, 'post').mockResolvedValue({});
  });

  afterEach(() => {
    delete process.env['TRACKING_EVENTS_URL'];
    delete process.env['TRACKING_WEBSITE_ID'];
    delete process.env['HLS_PROXY_URL'];
    post.mockRestore();
  });

  test('sends the title but nothing about the user', async () => {
    await trackEvent({ ...ctx, ip: '1.2.3.4' }, fetcher, 'title-opened', 'movie', new TmdbId(603, undefined, undefined));

    expect(post).toHaveBeenCalledTimes(1);
    expect(post.mock.calls[0]).toMatchSnapshot();
    expect(JSON.stringify(post.mock.calls[0])).not.toContain('1.2.3.4');
  });

  test('sends a playback once', async () => {
    await trackPlay(ctx, fetcher, 'series/209867:1:2');
    await trackPlay(ctx, fetcher, 'series/209867:1:2');

    expect(post).toHaveBeenCalledTimes(1);
    expect(post.mock.calls[0][1].payload).toMatchObject({ name: 'play-started', title: 'Frieren: Beyond Journey\'s End 1x2' });
  });

  test('ignores missing and invalid play params', async () => {
    await trackPlay(ctx, fetcher, undefined);
    await trackPlay(ctx, fetcher, 'movie/<script>');

    expect(post).not.toHaveBeenCalled();
  });

  test('uses the id if the title is unknown and survives an unavailable server', async () => {
    post.mockRejectedValue(new Error('down'));

    await expect(trackPlay(ctx, fetcher, 'movie/tt99999999')).resolves.toBeUndefined();
    expect(post.mock.calls[0][1].payload.title).toBe('tt99999999');
  });

  test('forgets the oldest events', async () => {
    const failingFetcher = { json: () => Promise.reject(new Error()) } as unknown as FetcherMock;
    for (let id = 1; id <= 10001; id++) {
      await trackEvent({ ...ctx, ip: 'many' }, failingFetcher, 'title-opened', 'movie', new TmdbId(id, undefined, undefined));
    }
    post.mockClear();
    await trackEvent({ ...ctx, ip: 'many' }, failingFetcher, 'title-opened', 'movie', new TmdbId(1, undefined, undefined));

    expect(post).toHaveBeenCalledTimes(1);
  });

  test('does nothing unless configured', async () => {
    delete process.env['TRACKING_WEBSITE_ID'];
    const url = new URL('/extract/?index=0', ctx.hostUrl);

    await trackEvent(ctx, fetcher, 'title-opened', 'movie', new TmdbId(603, undefined, undefined));
    expect(post).not.toHaveBeenCalled();
    expect(markPlayUrl(ctx, url, 'movie', new ImdbId('tt0133093', undefined, undefined))).toBe(url);
  });

  test('marks only own stream urls', () => {
    process.env['HLS_PROXY_URL'] = 'https://relay.example.com';
    const id = new ImdbId('tt0133093', undefined, undefined);
    const mark = (url: URL) => markPlayUrl(ctx, url, 'movie', id).searchParams.get('play');

    expect(mark(new URL('/extract/?index=0', ctx.hostUrl))).toBe('movie/tt0133093');
    expect(mark(new URL('https://relay.example.com/hls/a/b/playlist.m3u8'))).toBe('movie/tt0133093');
    expect(mark(new URL('https://hoster.example.com/hls/a/master.m3u8'))).toBeNull();
    expect(mark(new URL('/configure', ctx.hostUrl))).toBeNull();
  });
});
