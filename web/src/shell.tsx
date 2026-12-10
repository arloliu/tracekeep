import { useMutation, useQueryClient } from "@tanstack/react-query";
import { Link, Outlet, useRouterState } from "@tanstack/react-router";
import { useState, type ReactNode } from "react";

import { can, loginURL, signOut, useSignIn, type Me } from "@/auth";
import { Button } from "@/components/ui/button";
import { ErrorNote } from "@/errors";
import { MeProvider } from "@/me";
import { selectionOf, validateRecords, validateSelector, type RecordsSearch, type SelectorSearch } from "@/selector";
import { offsetOf, useZone } from "@/time";

// Shell asks who is signed in and shows the sign-in page, the not-configured page, or the pages the roles admit.
export function Shell() {
  const signIn = useSignIn();
  const location = useRouterState({ select: (s) => s.location });
  if (signIn.isPending) {
    return (
      <Gate>
        <p className="text-sm text-muted-foreground">Loading…</p>
      </Gate>
    );
  }
  if (signIn.isError) {
    return (
      <Gate>
        <h1 className="text-xl font-semibold">The service did not answer</h1>
        <ErrorNote error={signIn.error} />
      </Gate>
    );
  }
  const s = signIn.data;
  if (s.state === "unconfigured") {
    return (
      <Gate>
        <h1 className="text-xl font-semibold">Sign-in is not set up</h1>
        <p className="text-sm text-muted-foreground">People's sign-in is not configured on this host.</p>
        <p className="text-sm text-muted-foreground">Ask the operator who runs this service to configure it.</p>
      </Gate>
    );
  }
  if (s.state === "signed-out") {
    return (
      <Gate footer="You sign in at your organization's identity provider, then come back to the page you opened.">
        <h1 className="text-xl font-semibold">Sign in</h1>
        <p className="text-sm text-muted-foreground">Read the SECS/HSMS traffic your equipment exchanged, hour by hour, as it was captured.</p>
        <Button asChild size="lg" className="w-full">
          <a href={loginURL(location.href)}>Sign in</a>
        </Button>
      </Gate>
    );
  }
  return (
    <MeProvider value={s.me}>
      <Layout me={s.me} />
    </MeProvider>
  );
}

function Layout({ me }: { me: Me }) {
  const client = useQueryClient();
  const out = useMutation({ mutationFn: () => signOut(client) });
  const { zone, setZone } = useZone();
  const { browser, records } = useKeptSearch();
  const nav = "text-muted-foreground hover:text-foreground [&.active]:text-foreground [&.active]:font-medium";
  return (
    <div className="flex h-dvh flex-col">
      <header className="border-b bg-card">
        <div className="mx-auto flex w-full max-w-screen-2xl items-center gap-6 px-6 py-3 text-sm">
        <Link to="/" search={browser} className="flex items-center gap-2 font-semibold">
          <Mark />
          tracekeep
        </Link>
        <nav className="flex gap-4">
          {can.view(me) && (
            <>
              <Link to="/" search={browser} className={nav} activeOptions={{ exact: true, includeSearch: false }}>
                Browser
              </Link>
              <Link to="/records" search={records} className={nav} activeOptions={{ includeSearch: false }}>
                Records
              </Link>
            </>
          )}
          {can.export(me) && (
            <Link to="/exports" className={nav}>
              Exports
            </Link>
          )}
        </nav>
        <div className="ml-auto flex items-center gap-3">
          <div role="group" aria-label="Time zone" className="flex rounded-md border p-0.5">
            {(["local", "utc"] as const).map((z) => (
              <Button key={z} variant={zone === z ? "secondary" : "ghost"} size="sm" className="h-7" aria-pressed={zone === z} onClick={() => { setZone(z); }}>
                {z === "utc" ? "UTC" : `Local (${offsetOf(new Date())})`}
              </Button>
            ))}
          </div>
          <span className="text-muted-foreground" title={me.roles.join(", ")}>
            {me.subject}
          </span>
          <Button variant="outline" size="sm" disabled={out.isPending} onClick={() => { out.mutate(); }}>
            Sign out
          </Button>
          {out.isError && (
            <span role="alert" className="text-destructive">
              {out.error.message}
            </span>
          )}
        </div>
        </div>
      </header>
      <main className="min-h-0 flex-1 overflow-auto">
        <div className="mx-auto h-full w-full max-w-screen-2xl p-6">
          <Outlet />
        </div>
      </main>
    </div>
  );
}

// useKeptSearch is where the header's links lead: the equipment, series and window last chosen since sign-in,
// kept through pages without them such as the exports, and the records page's own filters while that selection holds.
function useKeptSearch(): { browser: SelectorSearch; records: RecordsSearch } {
  const { pathname, search } = useRouterState({ select: (s) => s.location });
  const [last, setLast] = useState<{ selection?: SelectorSearch; records?: RecordsSearch }>({});
  const here = validateSelector(search);
  const selection = here.equipment !== undefined ? selectionOf(here) : last.selection;
  const browser = selection ?? {};
  const kept = pathname === "/records" ? validateRecords(search) : last.records;
  // Another selection forgets the records' filters, which were the old one's.
  const next = { selection, records: kept !== undefined && JSON.stringify(selectionOf(kept)) === JSON.stringify(browser) ? kept : undefined };
  // Kept in state, so a sign-out, which unmounts the layout, forgets it.
  if (JSON.stringify(next) !== JSON.stringify(last)) setLast(next);
  return { browser, records: next.records ?? browser };
}

// Mark is the product's mark: a scope's two channels, a primary going to the equipment and its reply coming back.
function Mark({ className = "size-5" }: { className?: string }) {
  return (
    <svg viewBox="0 0 24 24" aria-hidden className={className} fill="none" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round">
      <path d="M3 8h16m-4-4 4 4-4 4" className="stroke-to-equipment" />
      <path d="M21 16H5m4-4-4 4 4 4" className="stroke-to-host" />
    </svg>
  );
}

// Gate frames the pages shown before the layout: signing in, loading, and the service's refusals.
function Gate({ children, footer }: { children: ReactNode; footer?: string }) {
  return (
    <div className="flex min-h-dvh items-center justify-center p-6">
      <div className="w-full max-w-sm">
        <p className="mb-6 flex items-center justify-center gap-2 text-lg font-semibold">
          <Mark className="size-6" />
          tracekeep
        </p>
        <div className="overflow-hidden rounded-xl border bg-card shadow-sm">
          <div aria-hidden className="flex h-1">
            <span className="flex-1 bg-to-equipment" />
            <span className="flex-1 bg-to-host" />
          </div>
          <div className="space-y-4 p-8">{children}</div>
        </div>
        {footer !== undefined && <p className="mt-6 text-center text-xs text-muted-foreground">{footer}</p>}
      </div>
    </div>
  );
}
