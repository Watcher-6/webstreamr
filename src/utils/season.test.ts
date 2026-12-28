import { createTestContext } from '../test';
import { FetcherMock } from './FetcherMock';
import { ImdbId, TmdbId } from './id';
import { alignEpisode, getSeasonSizes, SeasonSizes } from './season';

const fetcher = new FetcherMock(`${__dirname}/__fixtures__/season`);
const ctx = createTestContext();

const sizes = (...counts: number[]): SeasonSizes => new Map(counts.map((count, index) => [index + 1, count]));

describe('getSeasonSizes', () => {
  test('imdb ids use cinemeta', async () => {
    expect([...(await getSeasonSizes(ctx, fetcher, new ImdbId('tt9335498', 1, 1))).values()]).toStrictEqual([26, 7, 11, 11, 8]);
  });

  test('tmdb ids use tmdb without specials', async () => {
    expect([...(await getSeasonSizes(ctx, fetcher, new TmdbId(209867, 1, 1))).entries()]).toStrictEqual([[1, 38]]);
  });

  test('unknown to cinemeta', async () => {
    // synthetic fixtures
    expect(await getSeasonSizes(ctx, fetcher, new ImdbId('tt0000001', 1, 1))).toStrictEqual(new Map());
    expect(await getSeasonSizes(ctx, fetcher, new ImdbId('tt0000002', 1, 1))).toStrictEqual(new Map());
  });
});

describe('alignEpisode', () => {
  test('same seasons', () => {
    expect(alignEpisode(sizes(25, 12, 22), sizes(25, 12, 22), 3, 22)).toStrictEqual({ season: 3, episode: 22 });
  });

  test('site splits a season (Jujutsu Kaisen)', () => {
    const from = sizes(59);
    const to = sizes(24, 23, 12);
    expect(alignEpisode(from, to, 1, 24)).toStrictEqual({ season: 1, episode: 24 });
    expect(alignEpisode(from, to, 1, 25)).toStrictEqual({ season: 2, episode: 1 });
    expect(alignEpisode(from, to, 1, 59)).toStrictEqual({ season: 3, episode: 12 });
  });

  test('site merges seasons (Demon Slayer)', () => {
    const from = sizes(26, 7, 11, 11, 8);
    const to = sizes(26, 18, 11, 8);
    expect(alignEpisode(from, to, 2, 7)).toStrictEqual({ season: 2, episode: 7 });
    // season 3 has the same size on both sides but only its end lines up
    expect(alignEpisode(from, to, 3, 1)).toStrictEqual({ season: 2, episode: 8 });
    expect(alignEpisode(from, to, 4, 1)).toStrictEqual({ season: 3, episode: 1 });
    expect(alignEpisode(from, to, 5, 8)).toStrictEqual({ season: 4, episode: 8 });
  });

  test('extra episode in an earlier season does not shift a season of the same size', () => {
    expect(alignEpisode(sizes(25, 12), sizes(26, 12), 2, 3)).toStrictEqual({ season: 2, episode: 3 });
  });

  test('gives up if seasons do not line up (One Piece)', () => {
    expect(alignEpisode(sizes(8, 22, 17, 13), sizes(61, 16, 14, 39), 1, 8)).toStrictEqual({ season: 1, episode: 8 });
    expect(alignEpisode(sizes(8, 22, 17, 13), sizes(61, 16, 14, 39), 2, 1)).toBeUndefined();
  });

  test('episode missing on site or in catalogue', () => {
    expect(alignEpisode(sizes(12, 12), sizes(12, 3), 2, 4)).toBeUndefined();
    expect(alignEpisode(sizes(12), sizes(12, 12), 1, 13)).toBeUndefined();
    expect(alignEpisode(sizes(12), sizes(12, 12), 2, 1)).toBeUndefined();
  });

  test('seasons in any order', () => {
    expect(alignEpisode(sizes(24), new Map([[2, 12], [1, 12]]), 1, 13)).toStrictEqual({ season: 2, episode: 1 });
  });
});
