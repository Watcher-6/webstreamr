import * as cheerio from 'cheerio';
import memoize from 'memoizee';
import { ContentType } from 'stremio-addon-sdk';
import { Context, CountryCode } from '../types';
import { alignEpisode, Fetcher, getImdbId, getSeasonSizes, Id, ImdbId, SeasonSizes } from '../utils';
import { Source, SourceResult } from './Source';

interface AniWorldSuggestResponsePartial {
  shows: { url: string }[];
}

interface AniWorldShow {
  url: URL;
  name: string;
  seasons: number[];
}

// keyed by data-language-id, subtitles are burned in
const LANGUAGES: Record<string, { countryCodes: CountryCode[]; label: string }> = {
  1: { countryCodes: [CountryCode.de], label: 'German dub' },
  2: { countryCodes: [CountryCode.ja, CountryCode.en], label: 'Japanese, English subs' },
  3: { countryCodes: [CountryCode.ja, CountryCode.de], label: 'Japanese, German subs' },
};

export class AniWorld extends Source {
  public readonly id = 'aniworld';

  public readonly label = 'AniWorld';

  public readonly contentTypes: ContentType[] = ['movie', 'series'];

  public readonly countryCodes: CountryCode[] = [CountryCode.de, CountryCode.ja, CountryCode.en];

  public readonly baseUrl = 'https://aniworld.to';

  private readonly fetcher: Fetcher;

  public constructor(fetcher: Fetcher) {
    super();

    this.fetcher = fetcher;

    // needs a request per season, avoid repeating them for every episode
    this.getSiteSeasonSizes = memoize(this.getSiteSeasonSizes, {
      maxAge: 3600000, // 1 hour
      normalizer: ([, show]) => show.url.href,
      promise: true,
    });
  }

  public async handleInternal(ctx: Context, type: ContentType, id: Id): Promise<SourceResult[]> {
    const imdbId = await getImdbId(ctx, this.fetcher, id);

    const show = await this.findShow(ctx, imdbId);
    if (!show) {
      return [];
    }

    // movies are listed with a single episode
    const position = type === 'movie' ? { season: 1, episode: 1 } : await this.findPosition(ctx, show, id);
    if (!position) {
      return [];
    }

    const episodeUrl = this.buildUrl(show, `/staffel-${position.season}/episode-${position.episode}`);
    const title = type === 'movie' ? show.name : `${show.name} ${position.season}x${position.episode}`;

    const $ = cheerio.load(await this.fetcher.text(ctx, episodeUrl));

    return Promise.all(
      $('[data-play-url][data-language-id]')
        .toArray()
        .map(el => ({ playUrl: $(el).attr('data-play-url') as string, language: LANGUAGES[$(el).attr('data-language-id') as string] }))
        .filter((link): link is { playUrl: string; language: { countryCodes: CountryCode[]; label: string } } => !!link.language)
        .map(async ({ playUrl, language }) => ({
          url: await this.resolvePlayUrl(ctx, new URL(playUrl, this.baseUrl), episodeUrl),
          meta: { countryCodes: language.countryCodes, referer: `${this.baseUrl}/`, title: `${title} · ${language.label}` },
        })),
    );
  };

  private async findShow(ctx: Context, imdbId: ImdbId): Promise<AniWorldShow | undefined> {
    const { shows } = await this.fetcher.json(ctx, new URL(`/api/search/suggest?term=${imdbId.id}`, this.baseUrl)) as AniWorldSuggestResponsePartial;

    // shows can share an IMDb ID (e.g. a remaster), the original comes first
    if (!shows[0]) {
      return undefined;
    }

    const url = new URL(shows[0].url, this.baseUrl);
    const $ = cheerio.load(await this.fetcher.text(ctx, url));

    // the search also matches parts of an IMDb ID
    if (!$(`a[href*="/title/${imdbId.id}/"]`).length) {
      return undefined;
    }

    const seasons = $(`a[href^="${url.pathname}/staffel-"]`)
      .toArray()
      .map(el => Number(($(el).attr('href') as string).match(/\/staffel-(\d+)$/)?.[1] ?? 0))
      .filter(season => season > 0); // season 0 holds specials

    return { url, name: $('h1').first().text().trim(), seasons: [...new Set(seasons)] };
  }

  private async findPosition(ctx: Context, show: AniWorldShow, id: Id): Promise<{ season: number; episode: number } | undefined> {
    if (!id.season || !id.episode) {
      return undefined;
    }

    const [seasonSizes, siteSeasonSizes] = await Promise.all([
      getSeasonSizes(ctx, this.fetcher, id),
      this.getSiteSeasonSizes(ctx, show),
    ]);

    return alignEpisode(seasonSizes, siteSeasonSizes, id.season, id.episode);
  }

  private readonly getSiteSeasonSizes = async (ctx: Context, show: AniWorldShow): Promise<SeasonSizes> => {
    return new Map(await Promise.all(show.seasons.map(async (season): Promise<[number, number]> => {
      const seasonUrl = this.buildUrl(show, `/staffel-${season}`);
      const html = await this.fetcher.text(ctx, seasonUrl);

      return [season, new Set(html.match(new RegExp(`${seasonUrl.pathname}/episode-\\d+`, 'g'))).size];
    })));
  };

  private readonly buildUrl = (show: AniWorldShow, path: string): URL => new URL(`${show.url.pathname}${path}`, this.baseUrl);

  /** Play URLs redirect to the hoster. HEAD requests are blocked, so the target is taken from the body of the redirect. */
  private async resolvePlayUrl(ctx: Context, playUrl: URL, referer: URL): Promise<URL> {
    const $ = cheerio.load(await this.fetcher.text(ctx, playUrl, { headers: { Referer: referer.href }, maxRedirects: 0 }));

    return new URL($('a').attr('href') as string);
  }
}
