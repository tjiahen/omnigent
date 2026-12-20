// Collapsible breadcrumb for the Omnigent service owner: how to enable
// one-click GitLab OAuth for every Factory user. Collapsed by default,
// below the paste actions, hidden entirely once the env app is set.

import { useState } from "react";
import { Button } from "@/components/ui/button";

export function ownerSetupInstructions(redirectUri: string): string {
  return [
    "Enable one-click GitLab Connect for Factory channels:",
    "1. In GitLab, register an application (Admin or group Settings → Applications), scope api, redirect URI:",
    `   ${redirectUri}`,
    "2. Set on the Omnigent server (secret store, not the UI):",
    "   OMNIGENT_GITLAB_INSTANCE=https://gitlab.example.com",
    "   OMNIGENT_GITLAB_OAUTH_CLIENT_ID=<application id>",
    "   OMNIGENT_GITLAB_OAUTH_CLIENT_SECRET=<application secret>",
    "3. Restart the Omnigent server. Factory users then just click Connect with GitLab.",
  ].join("\n");
}

export function FactoryGitLabOwnerBreadcrumb({ redirectUri }: { redirectUri: string }) {
  const [open, setOpen] = useState(false);
  const [copied, setCopied] = useState(false);
  const instructions = ownerSetupInstructions(redirectUri);
  return (
    <div className="text-sm">
      <button
        type="button"
        className="text-muted-foreground text-xs underline"
        aria-expanded={open}
        onClick={() => setOpen((current) => !current)}
      >
        {open ? "▾" : "▸"} For Omnigent service owner: enable one-click OAuth
      </button>
      {open && (
        <div className="mt-2 flex flex-col gap-2 rounded-md border px-3 py-2">
          <p className="text-muted-foreground text-xs">
            Register a GitLab application (scope api) with this redirect URI, then set the
            environment on the Omnigent server and restart. Factory users then just click Connect;
            token paste keeps working meanwhile.
          </p>
          <pre className="overflow-auto rounded-md border p-2 font-mono text-xs">
            {instructions}
          </pre>
          <div>
            <Button
              type="button"
              size="sm"
              variant="outline"
              onClick={() => {
                void navigator.clipboard?.writeText(instructions).then(() => setCopied(true));
              }}
            >
              {copied ? "Copied" : "Copy instructions"}
            </Button>
          </div>
        </div>
      )}
    </div>
  );
}
