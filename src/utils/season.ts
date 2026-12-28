import { Context } from '../types';
import { Fetcher } from './Fetcher';
import { Id, ImdbId } from './id';
import { getTmdbSeasonSizes } from './tmdb';

/** Amount of episodes by season number, without specials. */
export type SeasonSizes = Map<number, number>;

interface CinemetaResponsePartial {
  meta?: { videos?: { season: number }[] };
}

const getCinemetaSeasonSizes = async (ctx: Context, fetcher: Fetcher, imdbId: ImdbId): Promise<SeasonSizes> => {
  const response = await fetcher.json(ctx, new URL(`https://v3-cinemeta.strem.io/meta/series/${imdbId.id}.json`)) as CinemetaResponsePartial;

  const sizes: SeasonSizes = new Map();
  response.meta?.videos?.filter(video => video.season > 0).forEach(video => sizes.set(video.season, (sizes.get(video.season) ?? 0) + 1));

  return sizes;
};

/** Season sizes of the catalogue the id comes from: IMDb ids are numbered by Cinemeta, which often splits seasons differently than TMDB. */
export const getSeasonSizes = async (ctx: Context, fetcher: Fetcher, id: Id): Promise<SeasonSizes> => {
  return id instanceof ImdbId ? await getCinemetaSeasonSizes(ctx, fetcher, id) : await getTmdbSeasonSizes(ctx, fetcher, id);
};

/**
 * Finds the season and episode on a site which splits a series into other seasons than the catalogue the request comes from,
 * e.g. TMDB has all 59 episodes of Jujutsu Kaisen in season 1 while sites use seasons with 24, 23 and 12 episodes.
 *
 * Episodes are counted through all seasons. This is only done if the requested season starts or ends together with a season of the site,
 * otherwise the episodes before it differ and the count would be off. Seasons with the same number and size are used as they are then.
 * Returns undefined if neither applies, because no result is better than the wrong episode.
 */
export const alignEpisode = (from: SeasonSizes, to: SeasonSizes, season: number, episode: number): { season: number; episode: number } | undefined => {
  const size = from.get(season);
  if (!size || episode > size) {
    return undefined;
  }

  const offset = [...from].reduce((sum, [number, size]) => number < season ? sum + size : sum, 0);

  const toSeasons = [...to].sort(([a], [b]) => a - b);

  let end = 0;
  const seasonEnds = toSeasons.map(([, size]) => end += size);

  if (![0, ...seasonEnds].some(seasonEnd => seasonEnd === offset || seasonEnd === offset + size)) {
    return to.get(season) === size ? { season, episode } : undefined;
  }

  const index = seasonEnds.findIndex(seasonEnd => offset + episode <= seasonEnd);
  if (index === -1) {
    return undefined;
  }

  const [toSeason, toSize] = toSeasons[index] as [number, number];

  return { season: toSeason, episode: offset + episode - ((seasonEnds[index] as number) - toSize) };
};
