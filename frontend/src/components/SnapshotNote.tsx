import { useEffect, useState } from "react";

export function SnapshotNote({ at, staleAt, className = "cm-card-description" }: {
  at?: string | null;
  staleAt?: string | null;
  className?: string;
}) {
  const [expired, setExpired] = useState<string | null>(null);

  useEffect(() => {
    if (!staleAt) return;
    const delay = Date.parse(staleAt) - Date.now();
    if (delay <= 0 || delay > 2_147_483_647) return;
    const timer = setTimeout(() => setExpired(staleAt), delay);
    return () => clearTimeout(timer);
  }, [staleAt, expired]);

  if (at === undefined) return null;
  const stale = staleAt && (staleAt === expired || Date.parse(staleAt) <= Date.now());
  return (
    <>
      <p className={className}>
        {at ? <>Listener snapshot from <time dateTime={at}>{new Date(at).toLocaleString()}</time>.</>
          : "Waiting for the listener’s first snapshot."}
      </p>
      {stale && <p className="cm-notice" role="status">Listener snapshot is stale. Showing the last recorded data.</p>}
    </>
  );
}
