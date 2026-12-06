import { Code, ConnectError } from "@connectrpc/connect";

// advice says, for the codes a person can act on, what to do next.
const advice: Partial<Record<Code, string>> = {
  [Code.PermissionDenied]: "Your account lacks the role this needs. Ask an administrator to grant it.",
  [Code.Unauthenticated]: "Your session ended. Sign in again to continue.",
  [Code.Unavailable]: "The service could not be reached. Try again in a moment.",
  [Code.ResourceExhausted]: "The service is busy. Try again in a moment.",
  [Code.DeadlineExceeded]: "This took too long. Narrow the window or the series and try again.",
  [Code.InvalidArgument]: "The request was refused. Correct it and try again.",
};

// ErrorNote says why an operation failed where its result would be, and what to do about it:
// its code and the server's own words follow, except for an ended session, whose message says nothing more.
export function ErrorNote({ error }: { error: unknown }) {
  const e = ConnectError.from(error);
  const detail = e.code === Code.Unauthenticated ? "" : e.rawMessage;
  return (
    <div role="alert" className="space-y-0.5 rounded-md border border-destructive/40 bg-destructive/5 px-3 py-2 text-sm text-destructive">
      <p>{advice[e.code] ?? `This failed (${Code[e.code]}).`}</p>
      {e.code !== Code.Unauthenticated && <p className="text-xs">{Code[e.code]}{detail !== "" && `: ${detail}`}</p>}
    </div>
  );
}
