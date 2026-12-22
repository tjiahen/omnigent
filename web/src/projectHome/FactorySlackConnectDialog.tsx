// Add Slack channel: admin connected workspace, user proves Channel Manager.
import { useEffect, useState } from "react";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import {
  connectSlackChannel,
  listProjectSlackWorkspaces,
  writeErrorMessage,
  type SlackWorkspace,
} from "@/lib/factoryApi";

export function FactorySlackConnectDialog({
  projectId,
  open,
  onOpenChange,
  onConnected,
}: {
  projectId: string;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onConnected: (message: string) => void;
}) {
  const [workspaces, setWorkspaces] = useState<SlackWorkspace[]>([]);
  const [workspaceId, setWorkspaceId] = useState("");
  const [channelId, setChannelId] = useState("");
  const [userToken, setUserToken] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (!open) return;
    listProjectSlackWorkspaces(projectId)
      .then((result) => {
        setWorkspaces(result.data);
        setWorkspaceId(result.data[0]?.id ?? "");
      })
      .catch((e) => setError(writeErrorMessage(e)));
  }, [open, projectId]);

  const connect = async () => {
    setBusy(true);
    setError(null);
    try {
      const result = await connectSlackChannel(projectId, {
        workspace_id: workspaceId,
        channel_id: channelId.trim(),
        user_token: userToken.trim(),
      });
      setUserToken("");
      onOpenChange(false);
      onConnected(
        `Slack channel ${result.channel_name ? `#${result.channel_name}` : channelId} connected in observe mode. Events URL path: ${result.events_path}`,
      );
    } catch (e) {
      setError(writeErrorMessage(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Add Slack channel</DialogTitle>
          <DialogDescription>
            An admin connects the workspace in Settings → Admin → Channels. You can connect a
            channel only if Slack says you are its Channel Manager or Channel Admin. Your user token
            proves who you are and is never stored. Invite the bot to the channel first.
          </DialogDescription>
        </DialogHeader>
        {workspaces.length === 0 ? (
          <p className="text-sm">
            No Slack workspace connected. Ask an admin to connect one in Settings → Admin →
            Channels.
          </p>
        ) : (
          <div className="flex flex-col gap-3">
            <select
              aria-label="Slack workspace"
              className="border-border bg-background rounded-md border px-3 py-2 text-sm"
              value={workspaceId}
              onChange={(e) => setWorkspaceId(e.target.value)}
            >
              {workspaces.map((item) => (
                <option key={item.id} value={item.id}>
                  {item.team_name ?? item.team_id}
                </option>
              ))}
            </select>
            <Input
              aria-label="Slack channel ID"
              placeholder="Channel ID (C0123ABCD)"
              value={channelId}
              onChange={(e) => setChannelId(e.target.value)}
            />
            <Input
              aria-label="Slack user token"
              type="password"
              autoComplete="off"
              placeholder="Your Slack user token (xoxp-…, checked once, never stored)"
              value={userToken}
              onChange={(e) => setUserToken(e.target.value)}
            />
          </div>
        )}
        {error && (
          <p role="alert" className="text-sm text-red-600">
            {error}
          </p>
        )}
        <DialogFooter>
          <Button variant="ghost" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button
            disabled={busy || !workspaceId || !channelId.trim() || !userToken.trim()}
            onClick={() => void connect()}
          >
            Check Channel Manager + connect
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
