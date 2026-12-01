/**
 * Query parameters Cloudflare appends while a browser solves its challenge
 * (`__cf_chl_tk`, `__cf_chl_rt_tk`, `__cf_chl_f_tk`, …). They're tied to the
 * user's own browser session, so they're meaningless to us. A link copied
 * from the address bar mid-challenge carries one.
 */
const CHALLENGE_PARAM = /^__cf_chl_/i;

/**
 * Removes challenge-session parameters from a user-supplied URL. Anything
 * that isn't a parseable URL is returned untouched, so the URL guard still
 * reports it, and so is a URL with nothing to remove.
 */
export function cleanUrl(rawUrl: string): string {
  let url: URL;
  try {
    url = new URL(rawUrl);
  } catch {
    return rawUrl;
  }
  const doomed = [...url.searchParams.keys()].filter((k) => CHALLENGE_PARAM.test(k));
  if (doomed.length === 0) return rawUrl;
  for (const key of doomed) url.searchParams.delete(key);
  return url.toString();
}
