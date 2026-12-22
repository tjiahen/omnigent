// GitLab.com by default; URL/private-network fields only for self-managed.
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";

export const PUBLIC_GITLAB_URL = "https://gitlab.com";
export type GitLabInstanceKind = "public" | "self-managed";

export function gitLabInstanceKindForUrl(url: string | null | undefined): GitLabInstanceKind {
  return url && url.replace(/\/$/, "") !== PUBLIC_GITLAB_URL ? "self-managed" : "public";
}

export function GitLabInstancePicker({
  name,
  kind,
  onKindChange,
  selfManagedUrl,
  onSelfManagedUrlChange,
  allowPrivate,
  onAllowPrivateChange,
  urlLabel,
  privateLabel,
}: {
  name: string;
  kind: GitLabInstanceKind;
  onKindChange: (kind: GitLabInstanceKind) => void;
  selfManagedUrl: string;
  onSelfManagedUrlChange: (url: string) => void;
  allowPrivate: boolean;
  onAllowPrivateChange: (allow: boolean) => void;
  urlLabel: string;
  privateLabel: string;
}) {
  return (
    <fieldset className="flex flex-col gap-2">
      <legend className="font-medium">GitLab</legend>
      <label className="flex items-center gap-2">
        <input
          type="radio"
          name={name}
          value="public"
          checked={kind === "public"}
          onChange={() => onKindChange("public")}
        />
        GitLab.com (default)
      </label>
      <label className="flex items-center gap-2">
        <input
          type="radio"
          name={name}
          value="self-managed"
          checked={kind === "self-managed"}
          onChange={() => onKindChange("self-managed")}
        />
        Self-managed GitLab
      </label>
      {kind === "self-managed" && (
        <div className="ml-6 grid gap-2 sm:grid-cols-2">
          <label className="flex flex-col gap-1">
            GitLab URL
            <Input
              aria-label={urlLabel}
              value={selfManagedUrl}
              onChange={(event) => onSelfManagedUrlChange(event.target.value)}
              placeholder="https://gitlab.example.com"
            />
          </label>
          <label className="flex items-center gap-2 pt-6">
            <Checkbox
              aria-label={privateLabel}
              checked={allowPrivate}
              onCheckedChange={(checked) => onAllowPrivateChange(checked === true)}
            />
            Allow private/internal network address
          </label>
        </div>
      )}
    </fieldset>
  );
}
