// Inline command splitting (shared by the server, blink-cli and the browser playground).

export class ProtocolError extends Error {}

/**
 * Split an inline command the way redis-cli users expect: whitespace separates arguments, and
 * "double" or 'single' quotes group them. Double quotes understand \n \r \t \" \\ and \xHH.
 */
export function splitInline(line: string): string[] {
  const out: string[] = [];
  let i = 0;
  const n = line.length;
  while (i < n) {
    while (i < n && isSpace(line.charCodeAt(i))) i++;
    if (i >= n) break;
    let cur = '';
    const q = line[i];
    if (q === '"' || q === "'") {
      i++;
      let closed = false;
      while (i < n) {
        const ch = line[i];
        if (q === '"' && ch === '\\' && i + 1 < n) {
          const e = line[i + 1];
          if (e === 'x' && i + 3 < n && isHex(line[i + 2]) && isHex(line[i + 3])) {
            cur += String.fromCharCode(parseInt(line.slice(i + 2, i + 4), 16));
            i += 4;
            continue;
          }
          cur += e === 'n' ? '\n' : e === 'r' ? '\r' : e === 't' ? '\t' : e === 'b' ? '\b' : e === 'a' ? '\x07' : e;
          i += 2;
          continue;
        }
        if (q === "'" && ch === '\\' && line[i + 1] === "'") {
          cur += "'";
          i += 2;
          continue;
        }
        if (ch === q) {
          closed = true;
          i++;
          break;
        }
        cur += ch;
        i++;
      }
      if (!closed) throw new ProtocolError('Protocol error: unbalanced quotes in request');
      if (i < n && !isSpace(line.charCodeAt(i))) throw new ProtocolError('Protocol error: unbalanced quotes in request');
    } else {
      while (i < n && !isSpace(line.charCodeAt(i))) cur += line[i++];
    }
    out.push(cur);
  }
  return out;
}

function isSpace(c: number): boolean {
  return c === 32 || c === 9 || c === 10 || c === 13 || c === 11 || c === 12;
}
function isHex(c: string | undefined): boolean {
  return c !== undefined && /[0-9a-fA-F]/.test(c);
}

