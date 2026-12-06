import type { ReactNode } from "react";

/**
 * Tiny syntax colouring for the two code samples on the landing page. It only knows what those
 * samples use (SQL statements with comments, and one shell command), so it stays a few lines long
 * and adds no dependency to the landing bundle.
 */

const SQL_KEYWORDS = new Set([
  "SELECT",
  "FROM",
  "WHERE",
  "UPDATE",
  "SET",
  "INSERT",
  "INTO",
  "VALUES",
  "DELETE",
  "AND",
  "OR",
  "NOT",
  "NULL",
  "ORDER",
  "BY",
  "LIMIT",
  "JOIN",
  "ON",
  "AS",
]);

// A comment to the end of the line, a quoted string, a number, or a word.
const SQL_TOKEN =
  /(--.*$)|('(?:[^']|'')*'|"[^"]*")|(\b\d+\b)|([A-Za-z_][A-Za-z0-9_]*)/g;

function sqlLine(text: string): ReactNode[] {
  const out: ReactNode[] = [];
  let last = 0;
  for (const match of text.matchAll(SQL_TOKEN)) {
    const start = match.index ?? 0;
    if (start > last) out.push(text.slice(last, start));
    const [token, comment, quoted, number, word] = match;
    let className: string | undefined;
    if (comment) className = "tok-com";
    else if (quoted) className = "tok-str";
    else if (number) className = "tok-num";
    else if (word && SQL_KEYWORDS.has(word.toUpperCase())) className = "tok-kw";
    out.push(
      className ? (
        <span key={start} className={className}>
          {token}
        </span>
      ) : (
        token
      ),
    );
    last = start + token.length;
  }
  if (last < text.length) out.push(text.slice(last));
  return out;
}

/** SQL, one line at a time so each line keeps its own stable key. */
export function SqlLines({
  lines,
}: {
  lines: { line: number; text: string }[];
}) {
  return lines.map(({ line, text }) => (
    <span key={line}>
      {sqlLine(text)}
      {"\n"}
    </span>
  ));
}

/** One shell command: the program, its subcommand, flags, and the values after them. */
export function ShellCommand({ command }: { command: string }) {
  const words = command.split(" ").filter(Boolean);
  return words.map((word, index) => {
    let className = "tok-val";
    if (index === 0) className = "tok-cmd";
    else if (index === 1) className = "tok-kw";
    else if (word.startsWith("-")) className = "tok-flag";
    else if (/^\d+(:\d+)?$/.test(word)) className = "tok-num";
    else if (index === words.length - 1) className = "tok-str";
    return (
      // biome-ignore lint/suspicious/noArrayIndexKey: static list, never reordered
      <span key={index}>
        {index > 0 && " "}
        <span className={className}>{word}</span>
      </span>
    );
  });
}
