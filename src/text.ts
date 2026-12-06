// Keep each Markdown card well below Feishu's byte limit and close/reopen code fences across cards.
export function splitText(text: string, limit = 6000): string[] {
  if (limit < 128) throw new Error('CHUNK_LIMIT_INVALID');
  const chunks: string[] = [];
  let body = '';
  let bytes = 0;
  let fence: string | null = null;
  const flush = () => {
    if (body) chunks.push(body + (fence ? '\n```' : ''));
    body = fence ? `${fence}\n` : '';
    bytes = Buffer.byteLength(body);
  };
  for (const line of text.split(/(?<=\n)/u)) {
    // A code fence line is kept whole unless it is itself pathologically long.
    const delimiter = line.trim().match(/^```[^`]*$/u);
    if (bytes + Buffer.byteLength(line) > limit - 64 && body) flush();
    for (const char of line) {
      const charBytes = Buffer.byteLength(char);
      if (bytes + charBytes > limit - 64) flush();
      body += char;
      bytes += charBytes;
    }
    if (delimiter) fence = fence ? null : line.trim().slice(0, 64);
  }
  if (body && !(fence && body === `${fence}\n`)) chunks.push(body + (fence ? '\n```' : ''));
  return chunks.length ? chunks : ['（无文本）'];
}
