import { createTestContext } from '../test';
import { FetcherMock, ImdbId } from '../utils';
import { KellerKino } from './KellerKino';

const ctx = createTestContext({ de: 'on' });

describe('KellerKino', () => {
  let source: KellerKino;

  beforeEach(() => {
    source = new KellerKino(new FetcherMock(`${__dirname}/__fixtures__/KellerKino`));
  });

  test('handle matrix', async () => {
    expect(await source.handle(ctx, 'movie', new ImdbId('tt0133093', undefined, undefined))).toMatchSnapshot();
  });

  test('handle yellowjackets s02e03', async () => {
    expect(await source.handle(ctx, 'series', new ImdbId('tt11041332', 2, 3))).toMatchSnapshot();
  });

  test('handle non-existent episode', async () => {
    expect(await source.handle(ctx, 'series', new ImdbId('tt11041332', 99, 99))).toHaveLength(0);
  });

  test('handle non-existent title', async () => {
    expect(await source.handle(ctx, 'movie', new ImdbId('tt0000001', undefined, undefined))).toHaveLength(0);
  });

  test('handle search result of another title', async () => {
    // synthetic fixtures: the search finds a page which belongs to another IMDb ID
    expect(await source.handle(ctx, 'movie', new ImdbId('tt9999991', undefined, undefined))).toHaveLength(0);
  });

  test('only uses german links of supported hosters', async () => {
    // synthetic fixtures: german voe and dood links next to an english and a veev one
    expect(await source.handle(ctx, 'movie', new ImdbId('tt9999992', undefined, undefined))).toMatchSnapshot();
  });
});
