// Admin setup for Slack workspaces: connect once, channel managers pick channels.
import { useEffect, useState } from "react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  connectSlackWorkspace,
  disconnectSlackWorkspace,
  listSlackWorkspacesAdmin,
  writeErrorMessage,
  type SlackWorkspace,
} from "@/lib/factoryApi";

export function SlackWorkspacesSettings() {
  const [items, setItems] = useState<SlackWorkspace[]>([]);
  const [botToken, setBotToken] = useState("");
  const [signingSecret, setSigningSecret] = useState("");
  const [adminToken, setAdminToken] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const refresh = async () => {
    try {
      setItems((await listSlackWorkspacesAdmin()).data);
    } catch (e) {
      setError(writeErrorMessage(e));
    }
  };
  useEffect(() => {
    void refresh();
  }, []);

  const connect = async () => {
    setBusy(true);
    setError(null);
    try {
      await connectSlackWorkspace({
        bot_token: botToken.trim(),
        signing_secret: signingSecret.trim(),
        admin_token: adminToken.trim() || undefined,
      });
      setBotToken("");
      setSigningSecret("");
      setAdminToken("");
      await refresh();
    } catch (e) {
      setError(writeErrorMessage(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="flex flex-col gap-3">
      {items.map((item) => (
        <div key={item.id} className="border-border rounded-lg border p-3 text-sm">
          <div className="flex items-center justify-between gap-3">
            <span>
              <span aria-hidden>{item.state === "connected" ? "● " : "○ "}</span>
              {item.team_name ?? item.team_id} · {item.state}
            </span>
            {item.state === "connected" && (
              <Button
                size="sm"
                variant="ghost"
                disabled={busy}
                onClick={() => {
                  setBusy(true);
                  setError(null);
                  void disconnectSlackWorkspace(item.id)
                    .then(refresh)
                    .catch((e) => setError(writeErrorMessage(e)))
                    .finally(() => setBusy(false));
                }}
              >
                Disconnect
              </Button>
            )}
          </div>
          <p className="text-muted-foreground mt-1">
            Events API request URL path: <code>{item.events_path}</code>
          </p>
          <p className="text-muted-foreground">
            Channel Manager check:{" "}
            {item.admin_token_configured
              ? "admin token set"
              : "needs Enterprise admin token (admin.roles:read)"}
          </p>
        </div>
      ))}
      <p className="text-muted-foreground text-sm">
        Paste the Slack app bot token and signing secret once. Factory users can then connect a
        channel only if Slack says they are its Channel Manager or Channel Admin.
      </p>
      <Input
        aria-label="Slack bot token"
        type="password"
        autoComplete="off"
        placeholder="Bot token (xoxb-…)"
        value={botToken}
        onChange={(e) => setBotToken(e.target.value)}
      />
      <Input
        aria-label="Slack signing secret"
        type="password"
        autoComplete="off"
        placeholder="Signing secret"
        value={signingSecret}
        onChange={(e) => setSigningSecret(e.target.value)}
      />
      <Input
        aria-label="Slack admin token"
        type="password"
        autoComplete="off"
        placeholder="Enterprise admin token for Channel Manager check (admin.roles:read)"
        value={adminToken}
        onChange={(e) => setAdminToken(e.target.value)}
      />
      {error && (
        <p role="alert" className="text-sm text-red-600">
          {error}
        </p>
      )}
      <div>
        <Button
          size="sm"
          disabled={busy || !botToken.trim() || !signingSecret.trim()}
          onClick={() => void connect()}
        >
          Connect Slack workspace
        </Button>
      </div>
    </div>
  );
}
