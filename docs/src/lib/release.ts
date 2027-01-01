import { version } from "../../package.json";

const slug = `changelog-${version.replaceAll(".", "-")}`;

export const latestRelease = { version, slug, href: `/docs/${slug}` };
