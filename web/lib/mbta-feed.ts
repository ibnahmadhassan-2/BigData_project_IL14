export type Resource = {
  id: string;
  type: string;
  attributes: Record<string, unknown>;
  relationships?: Record<string, { data: { id: string } | null }>;
};
type Feed = { data: Resource[]; included?: Resource[]; links?: { next?: string } };
const api = 'https://api-v3.mbta.com';

export async function readFeed(endpoint: string, query: Record<string, string>, timeoutMs = 8000): Promise<Feed> {
  const first = new URL('/' + endpoint, api);
  first.search = new URLSearchParams(query).toString();
  const resources = new Map<string, Resource>();
  const included = new Map<string, Resource>();
  const signal = AbortSignal.timeout(timeoutMs);
  for (let url: URL | null = first; url;) {
    const response: Response = await fetch(url, { cache: 'no-store', signal });
    if (!response.ok) throw new Error(`MBTA ${endpoint} returned ${response.status}`);
    const feed: Feed = await response.json();
    if (!Array.isArray(feed.data)) throw new Error(`Invalid MBTA ${endpoint} payload`);
    for (const row of feed.data) resources.set(row.id, row);
    for (const row of feed.included ?? []) included.set(row.type + ':' + row.id, row);
    const next: URL | null = feed.links?.next ? new URL(feed.links.next, api) : null;
    url = next?.origin === api && next.pathname === first.pathname ? next : null;
  }
  return { data: [...resources.values()], included: [...included.values()] };
}

export function memoFeed<T>(ttl: number, load: (key: string) => Promise<T>) {
  type CachedFeed = { at: number; pending: boolean; response: Promise<T> };
  const cache = new Map<string, CachedFeed>();
  return (key: string) => {
    const cached = cache.get(key);
    if (cached && (cached.pending || Date.now() - cached.at < ttl)) return cached.response;
    const request: CachedFeed = {
      at: Date.now(),
      pending: true,
      response: load(key).catch((error: unknown) => {
        cache.delete(key);
        throw error;
      }).finally(() => { request.pending = false; }),
    };
    cache.set(key, request);
    return request.response;
  };
}
