// Star count of the GitHub repository, fetched on the server and cached for an hour, so that browsers never
// call the GitHub API, which allows 60 unauthenticated calls per hour and IP.

const REPO_API = "https://api.github.com/repos/Rana718/FyroDB";

// Last known star count. Shown when GitHub is unreachable or rate-limits the server;
// bump it now and then so the fallback stays close to the live number.
export const FALLBACK_STARS = 218;

// Newest count this server process has seen, so a failed refresh keeps it instead of
// dropping back to the constant.
let lastKnownStars: number | null = null;

/** Formats a star count in compact notation, for example 218 or 1.2k. */
export function formatStars(count: number): string {
   return new Intl.NumberFormat("en", { notation: "compact" }).format(count);
}

/** Live star count, else the last one this process saw, else FALLBACK_STARS. Only 200 responses are cached.
 *  GITHUB_TOKEN is optional, raises the rate limit, and never reaches client code. */
export async function getGitHubStars(): Promise<number> {
   const headers: Record<string, string> = {
      Accept: "application/vnd.github+json",
      "X-GitHub-Api-Version": "2022-11-28",
   };
   const token = process.env.GITHUB_TOKEN;
   if (token) headers.Authorization = `Bearer ${token}`;

   const fallback = lastKnownStars ?? FALLBACK_STARS;
   try {
      const response = await fetch(REPO_API, {
         headers,
         next: { revalidate: 3600 },
         signal: AbortSignal.timeout(5000),
      });
      if (!response.ok) return fallback;
      const data: { stargazers_count?: unknown } = await response.json();
      if (typeof data.stargazers_count !== "number") return fallback;
      lastKnownStars = data.stargazers_count;
      return lastKnownStars;
   } catch {
      return fallback;
   }
}
