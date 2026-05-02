// Glob matching with Redis's KEYS/SCAN semantics: * ? [abc] [^a] [a-z] and \ escapes.

export function globMatch(pattern: string, str: string): boolean {
  return match(pattern, 0, str, 0, 0);
}

function match(p: string, pi: number, s: string, si: number, depth: number): boolean {
  if (depth > 1000) return false; // pathological patterns; Redis has a similar nesting cap
  while (pi < p.length) {
    const c = p[pi];
    if (c === '*') {
      while (p[pi + 1] === '*') pi++;
      if (pi + 1 === p.length) return true;
      for (let k = si; k <= s.length; k++) if (match(p, pi + 1, s, k, depth + 1)) return true;
      return false;
    }
    if (si >= s.length) return false;
    if (c === '?') {
      pi++;
      si++;
      continue;
    }
    if (c === '[') {
      let j = pi + 1;
      const negate = p[j] === '^';
      if (negate) j++;
      let matched = false;
      while (j < p.length && p[j] !== ']') {
        if (p[j] === '\\' && j + 1 < p.length) {
          if (p[j + 1] === s[si]) matched = true;
          j += 2;
        } else if (p[j + 1] === '-' && j + 2 < p.length && p[j + 2] !== ']') {
          let lo = p.charCodeAt(j);
          let hi = p.charCodeAt(j + 2);
          if (lo > hi) [lo, hi] = [hi, lo];
          const ch = s.charCodeAt(si);
          if (ch >= lo && ch <= hi) matched = true;
          j += 3;
        } else {
          if (p[j] === s[si]) matched = true;
          j++;
        }
      }
      if (negate) matched = !matched;
      if (!matched) return false;
      pi = j < p.length ? j + 1 : j;
      si++;
      continue;
    }
    if (c === '\\' && pi + 1 < p.length) pi++;
    if (p[pi] !== s[si]) return false;
    pi++;
    si++;
  }
  return si === s.length;
}
