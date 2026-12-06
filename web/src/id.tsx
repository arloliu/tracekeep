import { useState } from "react";

// copyText copies text, failing where the page has no clipboard, as on a plain-HTTP origin.
export async function copyText(text: string): Promise<boolean> {
  try {
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- absent outside secure contexts, whatever the types say
    if (!navigator.clipboard) return false;
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    return false;
  }
}

// ShortId shows an ID by its first eight characters, enough to tell captures apart on a page, the whole ID its title;
// with copy, a button copies the whole ID.
export function ShortId({ id, copy = true }: { id: string; copy?: boolean }) {
  const [copied, setCopied] = useState<boolean | undefined>();
  return (
    <span className="inline-flex items-center gap-1">
      <span className="font-mono text-xs" title={id}>{id.slice(0, 8)}</span>
      {copy && (
        <button
          type="button"
          aria-label={`Copy ${id}`}
          className="rounded px-1 text-xs text-muted-foreground hover:bg-muted hover:text-foreground"
          onClick={() => { void copyText(id).then(setCopied); }}
        >
          {copied === undefined ? "copy" : copied ? "copied" : "copy failed; select the title"}
        </button>
      )}
    </span>
  );
}
