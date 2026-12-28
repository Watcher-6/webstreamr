import { createTestContext } from '../test';
import { FetcherMock, ImdbId, TmdbId } from '../utils';
import { AniWorld } from './AniWorld';

const ctx = createTestContext({ de: 'on' });

describe('AniWorld', () => {
  let source: AniWorld;

  beforeEach(() => {
    source = new AniWorld(new FetcherMock(`${__dirname}/__fixtures__/AniWorld`));
  });

  test('handle your name', async () => {
    expect(await source.handle(ctx, 'movie', new ImdbId('tt5311514', undefined, undefined))).toMatchSnapshot();
  });

  test('handle frieren s02e01 by imdb id', async () => {
    expect(await source.handle(ctx, 'series', new ImdbId('tt22248376', 2, 1))).toMatchSnapshot();
  });

  test('handle frieren s01e29 by tmdb id from the second season', async () => {
    const streams = await source.handle(ctx, 'series', new TmdbId(209867, 1, 29));
    expect(streams.length).toBeGreaterThan(0);
    expect(streams[0]?.meta.title).toBe('Frieren: Beyond Journey\'s End 2x1 · German dub');
  });

  test('handle non-existent episode', async () => {
    expect(await source.handle(ctx, 'series', new ImdbId('tt22248376', 1, 99))).toHaveLength(0);
  });

  test('handle specials', async () => {
    expect(await source.handle(ctx, 'series', new ImdbId('tt22248376', 0, 1))).toHaveLength(0);
  });

  test('handle non-anime title', async () => {
    expect(await source.handle(ctx, 'series', new ImdbId('tt0903747', 1, 1))).toHaveLength(0);
  });

  test('handle search result of another title', async () => {
    // synthetic fixture: the search finds Your Name by a part of its IMDb ID
    expect(await source.handle(ctx, 'movie', new ImdbId('tt531151', undefined, undefined))).toHaveLength(0);
  });
});
