import * as cheerio from 'cheerio';
import { ContentType } from 'stremio-addon-sdk';
import { Context, CountryCode } from '../types';
import { Fetcher, getImdbId, Id, ImdbId } from '../utils';
import { Source, SourceResult } from './Source';

interface KellerKinoPlayerPartial {
  imdb: string;
  sources: {
    // both are 0 for movies
    season: number;
    episode: number;
    language: string;
    platform: string;
    primary_id: string;
  }[];
}

// the site's player also knows "veev", which we have no extractor for
const EMBED_URLS: Record<string, string> = {
  dood: 'https://myvidplay.com/e/',
  voe: 'https://voe.sx/e/',
};

export class KellerKino extends Source {
  public readonly id = 'kellerkino';

  public readonly label = 'KellerKino';

  public readonly contentTypes: ContentType[] = ['movie', 'series'];

  public readonly countryCodes: CountryCode[] = [CountryCode.de];

  public readonly baseUrl = 'https://kellerkino.to';

  private readonly fetcher: Fetcher;

  public constructor(fetcher: Fetcher) {
    super();

    this.fetcher = fetcher;
  }

  public async handleInternal(ctx: Context, _type: string, id: Id): Promise<SourceResult[]> {
    const imdbId = await getImdbId(ctx, this.fetcher, id);

    const page = await this.findPage(ctx, imdbId);
    if (!page) {
      return [];
    }

    const playerUrl = new URL(`/engine/ajax/controller.php?mod=video_manager&action=player&post_id=${page.postId}`, this.baseUrl);
    const player = await this.fetcher.json(ctx, playerUrl, { headers: { Referer: page.url.href } }) as KellerKinoPlayerPartial;
    if (player.imdb !== imdbId.id) {
      return [];
    }

    const title = imdbId.season ? `${page.name} ${imdbId.season}x${imdbId.episode}` : page.name;

    return player.sources
      .filter(source => source.season === (imdbId.season ?? 0) && source.episode === (imdbId.episode ?? 0))
      .filter(source => source.language === 'german' && source.platform in EMBED_URLS)
      .map(source => ({
        url: new URL(`${EMBED_URLS[source.platform]}${source.primary_id}`),
        meta: { countryCodes: [CountryCode.de], referer: page.url.href, title },
      }));
  };

  private async findPage(ctx: Context, imdbId: ImdbId): Promise<{ url: URL; postId: string; name: string } | undefined> {
    const searchUrl = new URL(`/index.php?do=search&subaction=search&story=${imdbId.id}`, this.baseUrl);

    const $ = cheerio.load(await this.fetcher.text(ctx, searchUrl));

    const link = $('#dle-content article h2 a[href]').first();
    const postId = link.attr('href')?.match(/\/(\d+)-[^/]*\.html$/)?.[1];
    if (!postId) {
      return undefined;
    }

    return { url: new URL(link.attr('href') as string, this.baseUrl), postId, name: link.text().trim() };
  };
}
