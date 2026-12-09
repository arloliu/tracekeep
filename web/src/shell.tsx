import { useMutation, useQueryClient } from "@tanstack/react-query";
import { Link, Outlet, useRouterState } from "@tanstack/react-router";
import type { ReactNode } from "react";

import { can, loginURL, signOut, useSignIn, type Me } from "@/auth";
import { Button } from "@/components/ui/button";
import { ErrorNote } from "@/errors";
import { MeProvider } from "@/me";
import { selectionOf, validateSelector } from "@/selector";
import { offsetOf, useZone } from "@/time";

// Shell asks who is signed in and shows the sign-in page, the not-configured page, or the pages the roles admit.
export function Shell() {
  const signIn = useSignIn();
  const location = useRouterState({ select: (s) => s.location });
  if (signIn.isPending) return <Centered>Loading…</Centered>;
  if (signIn.isError) {
    return (
      <Centered>
        <ErrorNote error={signIn.error} />
      </Centered>
    );
  }
  const s = signIn.data;
  if (s.state === "unconfigured") {
    return (
      <Centered>
        <h1 className="text-xl font-semibold">tracekeep</h1>
        <p className="text-muted-foreground">People's sign-in is not configured on this host.</p>
      </Centered>
    );
  }
  if (s.state === "signed-out") {
    return (
      <Centered>
        <h1 className="text-xl font-semibold">tracekeep</h1>
        <p className="text-muted-foreground">Sign in to browse the traffic logs.</p>
        <Button asChild>
          <a href={loginURL(location.href)}>Sign in</a>
        </Button>
      </Centered>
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
  // The browser's and the records' links keep the page's equipment, series and window.
  const keep = selectionOf(validateSelector(useRouterState({ select: (s) => s.location.search })));
  const nav = "text-muted-foreground hover:text-foreground [&.active]:text-foreground [&.active]:font-medium";
  return (
    <div className="flex h-dvh flex-col">
      <header className="flex items-center gap-6 border-b px-6 py-3 text-sm">
        <Link to="/" className="font-semibold">
          tracekeep
        </Link>
        <nav className="flex gap-4">
          {can.view(me) && (
            <>
              <Link to="/" search={keep} className={nav} activeOptions={{ exact: true, includeSearch: false }}>
                Browser
              </Link>
              <Link to="/records" search={keep} className={nav} activeOptions={{ includeSearch: false }}>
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
      </header>
      <main className="min-h-0 flex-1 overflow-auto p-6">
        <Outlet />
      </main>
    </div>
  );
}

function Centered({ children }: { children: ReactNode }) {
  return <div className="flex min-h-screen flex-col items-center justify-center gap-4 p-6 text-center">{children}</div>;
}
