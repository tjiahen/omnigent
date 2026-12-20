import { useEffect, useId, useRef, useState, type KeyboardEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Spinner } from "@/components/ui/spinner";
import { Textarea } from "@/components/ui/textarea";
import { getApiBasePath } from "@/lib/basePath";
import { isFeatureEnabled } from "@/lib/capabilities";
import { useServerInfo } from "@/lib/CapabilitiesContext";
import {
  createGitLabBotToken,
  gitlabOAuthSource,
  createGitLabWebhook,
  factoryKeys,
  getFactoryOptInSettings,
  linkGitLabProject,
  listGitLabLinks,
  listGitLabOAuthApps,
  removeGitLabOAuthApp,
  setGitLabOAuthApp,
  startGitLabOAuth,
  removeGitLabServiceAccount,
  repairGitLabLink,
  setGitLabPolicy,
  setGitLabServiceAccount,
  unlinkGitLabProject,
  writeErrorMessage,
  type GitLabLink,
  type GitLabLinkInput,
  type GitLabPolicy,
} from "@/lib/factoryApi";
import { isImeCompositionKeyEvent } from "@/lib/ime";
import { ApiError } from "@/lib/sessionsApi";
import { FactoryGitLabOwnerBreadcrumb } from "./FactoryGitLabOwnerBreadcrumb";
import { useFactoryFeature } from "./useFactoryProject";

const POLICY_TOGGLES: { key: keyof GitLabPolicy; label: string }[] = [
  { key: "issue_opened", label: "Issue opened" },
  { key: "mr_lifecycle", label: "Merge request opened, merged or closed" },
  { key: "mr_updates", label: "Every merge request update" },
  { key: "pipeline_failed", label: "Pipeline failed (tracked merge requests)" },
  { key: "notes", label: "Notes and mentions" },
];

const STATE_LABELS = {
  starting: "Starting",
  active: "Active",
  needs_repair: "Needs repair",
} as const;

/** Mount GitLab-link requests only while Factory is available to this project reader. */
export function FactoryGitLabLinksSettings({
  projectId,
  canManage,
}: {
  projectId: string;
  canManage: boolean;
}) {
  const info = useServerInfo();
  const sharedFactoryOn = useFactoryFeature();
  const featureOn = canManage ? isFeatureEnabled(info, "factory") : sharedFactoryOn;
  return featureOn ? (
    <ProjectGitLabLinksSettings projectId={projectId} canManage={canManage} />
  ) : null;
}

function ProjectGitLabLinksSettings({
  projectId,
  canManage,
}: {
  projectId: string;
  canManage: boolean;
}) {
  const settings = useQuery({
    queryKey: factoryKeys.optIn(projectId),
    queryFn: () => getFactoryOptInSettings(projectId),
    retry: false,
  });
  if (settings.isPending) {
    return (
      <div className="flex items-center gap-2 text-muted-foreground text-sm" role="status">
        <Spinner className="size-4" aria-hidden="true" /> Loading GitLab settings…
      </div>
    );
  }
  if (settings.isError && settings.data === undefined) {
    return (
      <div className="flex flex-col items-start gap-2 text-sm">
        <p role="alert">Couldn’t load GitLab settings.</p>
        <Button type="button" size="sm" variant="outline" onClick={() => void settings.refetch()}>
          Try again
        </Button>
      </div>
    );
  }
  if (settings.data?.enabled !== true || settings.data.beta_available !== true) {
    return (
      <p role="status">
        GitLab {canManage ? "project management is" : "projects are"} unavailable for this project.
      </p>
    );
  }
  return <EnabledGitLabLinksSettings projectId={projectId} canManage={canManage} />;
}

function EnabledGitLabLinksSettings({
  projectId,
  canManage,
}: {
  projectId: string;
  canManage: boolean;
}) {
  const queryClient = useQueryClient();
  const linksKey = factoryKeys.gitlabLinks(projectId);
  const titleId = useId();
  const [draft, setDraft] = useState({
    instance_url: "",
    gitlab_project_id: "",
    project_path: "",
    bot_username: "",
    allow_private_instance: false,
  });
  // The secret is shown once, from the link/repair response that issued it.
  const [issued, setIssued] = useState<GitLabLink | null>(null);
  const links = useQuery({
    queryKey: linksKey,
    queryFn: () => listGitLabLinks(projectId),
    retry: false,
    refetchOnWindowFocus: false,
    refetchInterval: (query) =>
      query.state.data?.data.some((link) => link.state === "starting") ? 15000 : false,
  });
  const refresh = () => queryClient.invalidateQueries({ queryKey: linksKey });
  const oauthApps = useQuery({
    queryKey: factoryKeys.gitlabOAuthApps(projectId),
    queryFn: () => listGitLabOAuthApps(projectId),
    enabled: canManage,
    retry: false,
  });
  const instanceTouched = useRef(false);
  const defaultInstanceUrl = oauthApps.data?.env.default_instance_url ?? null;
  // Prefill the service owner's default instance; user override wins.
  useEffect(() => {
    if (defaultInstanceUrl && !instanceTouched.current) {
      setDraft((current) => ({ ...current, instance_url: defaultInstanceUrl }));
    }
  }, [defaultInstanceUrl]);
  const link = useMutation({
    mutationFn: (submitted: GitLabLinkInput) => linkGitLabProject(projectId, submitted),
    onSuccess: async (created) => {
      setIssued(created.webhook_secret ? created : null);
      await refresh();
      instanceTouched.current = false;
      setDraft({
        instance_url: defaultInstanceUrl ?? "",
        gitlab_project_id: "",
        project_path: "",
        bot_username: "",
        allow_private_instance: false,
      });
    },
  });
  const repair = useMutation({
    mutationFn: (linkId: string) => repairGitLabLink(projectId, linkId),
    onSuccess: async (repaired) => {
      setIssued(repaired);
      await refresh();
    },
  });
  const unlink = useMutation({
    mutationFn: async (linkId: string) => {
      try {
        return await unlinkGitLabProject(projectId, linkId);
      } catch (error) {
        if (error instanceof ApiError && error.status === 404) return;
        throw error;
      }
    },
    onSettled: refresh,
  });
  const currentLinks = links.data?.data ?? [];
  const projectNumber = Number(draft.gitlab_project_id);
  const canSubmit =
    draft.instance_url.trim() !== "" &&
    Number.isInteger(projectNumber) &&
    projectNumber > 0 &&
    !link.isPending;
  const submit = () => {
    if (!canSubmit) return;
    link.mutate({
      instance_url: draft.instance_url.trim(),
      gitlab_project_id: projectNumber,
      ...(draft.project_path.trim() ? { project_path: draft.project_path.trim() } : {}),
      ...(draft.bot_username.trim() ? { bot_username: draft.bot_username.trim() } : {}),
      ...(draft.allow_private_instance ? { allow_private_instance: true } : {}),
    });
  };
  const submitOnEnter = (event: KeyboardEvent<HTMLInputElement>) => {
    if (event.key !== "Enter" || isImeCompositionKeyEvent(event)) return;
    event.preventDefault();
    submit();
  };

  if (canManage && links.error instanceof ApiError && links.error.status === 404) return null;

  return (
    <section className="flex flex-col gap-3 border-t pt-4" aria-labelledby={titleId}>
      <div>
        <h3 id={titleId} className="flex items-center gap-2 font-medium text-ui">
          GitLab projects <Badge variant="outline">Beta</Badge>
        </h3>
        <p className="text-muted-foreground text-sm">
          {canManage
            ? "Link GitLab projects whose issues, merge requests and pipelines should reach this project. A GitLab project can belong to only one project. Changes save immediately."
            : "GitLab projects linked to this project send their events to its Lead. Your project role has read-only access to these connection details."}
        </p>
      </div>

      {canManage && <GitLabOAuthNotice />}
      {canManage && <GitLabOAuthAppPanel projectId={projectId} />}
      {issued?.webhook_secret && (
        <WebhookSetupNotice projectId={projectId} link={issued} onDismiss={() => setIssued(null)} />
      )}

      {links.isPending ? (
        <div className="flex items-center gap-2 text-muted-foreground text-sm" role="status">
          <Spinner className="size-4" /> Loading linked GitLab projects…
        </div>
      ) : links.isError && links.data === undefined ? (
        <div className="flex flex-col items-start gap-2">
          <p role="alert" className="text-destructive text-sm">
            {writeErrorMessage(links.error)}
          </p>
          <Button type="button" size="sm" variant="outline" onClick={() => void links.refetch()}>
            Try again
          </Button>
        </div>
      ) : currentLinks.length === 0 ? (
        <p className="text-muted-foreground text-sm">No GitLab projects linked.</p>
      ) : (
        <ul className="flex flex-col gap-2" aria-label="Linked GitLab projects">
          {currentLinks.map((current) => (
            <GitLabLinkRow
              key={current.id}
              projectId={projectId}
              link={current}
              canManage={canManage}
              oauthSource={gitlabOAuthSource(oauthApps.data, current.instance_url)}
              busy={repair.isPending || unlink.isPending}
              onRepair={() => repair.mutate(current.id)}
              onUnlink={() => unlink.mutate(current.id)}
            />
          ))}
        </ul>
      )}
      {canManage && repair.isError && (
        <p role="alert" className="text-destructive text-sm">
          {writeErrorMessage(repair.error)}
        </p>
      )}
      {canManage && unlink.isError && (
        <p role="alert" className="text-destructive text-sm">
          {writeErrorMessage(unlink.error)}
        </p>
      )}

      {canManage && (
        <>
          <div className="grid gap-2 sm:grid-cols-2">
            <label className="flex flex-col gap-1 text-sm">
              <span>Instance URL</span>
              <Input
                value={draft.instance_url}
                onChange={(event) => {
                  instanceTouched.current = true;
                  setDraft((current) => ({ ...current, instance_url: event.target.value }));
                }}
                placeholder="https://gitlab.com"
                maxLength={300}
                onKeyDown={submitOnEnter}
              />
            </label>
            <label className="flex flex-col gap-1 text-sm">
              <span>GitLab project ID</span>
              <Input
                value={draft.gitlab_project_id}
                onChange={(event) =>
                  setDraft((current) => ({ ...current, gitlab_project_id: event.target.value }))
                }
                placeholder="42"
                inputMode="numeric"
                maxLength={20}
                onKeyDown={submitOnEnter}
              />
            </label>
            <label className="flex flex-col gap-1 text-sm">
              <span>Project path (optional)</span>
              <Input
                value={draft.project_path}
                onChange={(event) =>
                  setDraft((current) => ({ ...current, project_path: event.target.value }))
                }
                placeholder="group/project"
                maxLength={300}
                onKeyDown={submitOnEnter}
              />
            </label>
            <label className="flex flex-col gap-1 text-sm">
              <span>Bot username (optional)</span>
              <Input
                value={draft.bot_username}
                onChange={(event) =>
                  setDraft((current) => ({ ...current, bot_username: event.target.value }))
                }
                placeholder="factory-bot"
                maxLength={100}
                onKeyDown={submitOnEnter}
              />
            </label>
            <label className="flex items-center gap-2 text-sm sm:col-span-2">
              <Checkbox
                checked={draft.allow_private_instance}
                onCheckedChange={(checked) =>
                  setDraft((current) => ({
                    ...current,
                    allow_private_instance: checked === true,
                  }))
                }
              />
              <span>Allow a private or self-hosted instance on a local network</span>
            </label>
          </div>
          {link.isError && (
            <p role="alert" className="text-destructive text-sm">
              {writeErrorMessage(link.error)}
            </p>
          )}
          <div>
            <Button
              type="button"
              size="sm"
              disabled={!canSubmit}
              loading={link.isPending}
              onClick={submit}
            >
              Connect GitLab project
            </Button>
          </div>
        </>
      )}
    </section>
  );
}

/** The paste-into-GitLab steps, with the secret that is shown only once. */
function WebhookSetupNotice({
  projectId,
  link,
  onDismiss,
}: {
  projectId: string;
  link: GitLabLink;
  onDismiss: () => void;
}) {
  const path = (
    link.webhook_path ?? `/v1/projects/{project_id}/gitlab/webhooks/${link.id}`
  ).replace("{project_id}", encodeURIComponent(projectId));
  const receiverUrl = `${window.location.origin}${getApiBasePath()}${path}`;
  return (
    <div className="flex flex-col gap-2 rounded-md border px-3 py-2 text-sm" role="note">
      <p className="font-medium">Finish setup in GitLab</p>
      <p className="text-muted-foreground">
        In the GitLab project, open Settings → Webhooks and add a webhook with this URL, paste the
        secret into the Signing token field (Secret token only on GitLab without signing support),
        ticking the issue, merge request, comment and pipeline triggers. Send a test delivery; the
        link turns Active when it arrives. The secret is shown only once.
      </p>
      <label className="flex flex-col gap-1">
        <span>Webhook URL</span>
        <Input readOnly value={receiverUrl} onFocus={(event) => event.target.select()} />
      </label>
      <label className="flex flex-col gap-1">
        <span>Signing token (whsec_…)</span>
        <Input
          readOnly
          value={link.webhook_secret ?? ""}
          onFocus={(event) => event.target.select()}
        />
      </label>
      <div>
        <Button type="button" size="sm" variant="outline" onClick={onDismiss}>
          Done
        </Button>
      </div>
    </div>
  );
}

function GitLabLinkRow({
  projectId,
  link,
  canManage,
  oauthSource,
  busy,
  onRepair,
  onUnlink,
}: {
  projectId: string;
  link: GitLabLink;
  canManage: boolean;
  oauthSource: "env" | "project" | "none";
  busy: boolean;
  onRepair: () => void;
  onUnlink: () => void;
}) {
  const name = link.project_path ?? `Project ${link.gitlab_project_id}`;
  return (
    <li className="flex flex-col gap-2 rounded-md border px-3 py-2">
      <div className="flex items-center justify-between gap-3">
        <div className="min-w-0 text-sm">
          <p className="truncate font-medium">{name}</p>
          <p className="truncate text-muted-foreground">
            {link.instance_url} · project {link.gitlab_project_id}
          </p>
          <p className="text-muted-foreground text-xs">
            {link.state === "starting"
              ? "Waiting for the first verified delivery from GitLab."
              : link.last_delivery_at
                ? `Last delivery ${new Date(link.last_delivery_at * 1000).toLocaleString()}`
                : "No deliveries yet."}
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Badge variant="outline">{STATE_LABELS[link.state]}</Badge>
          <a
            className="text-sm underline"
            href={`?tab=channels&channel=${encodeURIComponent(link.id)}`}
            aria-label={`Open channel for ${name}`}
          >
            Open channel
          </a>
          {canManage && (
            <Button
              type="button"
              size="sm"
              variant="outline"
              disabled={busy}
              onClick={onRepair}
              aria-label={`Repair ${name}`}
            >
              Repair
            </Button>
          )}
          {canManage && (
            <Button
              type="button"
              size="sm"
              variant="outline"
              disabled={busy}
              onClick={onUnlink}
              aria-label={`Unlink ${name}`}
            >
              Unlink
            </Button>
          )}
        </div>
      </div>
      {canManage && link.policy && (
        <GitLabPolicyEditor projectId={projectId} link={link} name={name} />
      )}
      {canManage && link.service_account && (
        <GitLabServiceAccountEditor
          projectId={projectId}
          link={link}
          name={name}
          oauthSource={oauthSource}
        />
      )}
    </li>
  );
}

/** Event toggles and the CEL filter; the server validates and refuses bad CEL. */
function GitLabPolicyEditor({
  projectId,
  link,
  name,
}: {
  projectId: string;
  link: GitLabLink;
  name: string;
}) {
  const queryClient = useQueryClient();
  const [policy, setPolicy] = useState<GitLabPolicy>(link.policy as GitLabPolicy);
  const [celFilter, setCelFilter] = useState(link.cel_filter ?? "");
  const save = useMutation({
    mutationFn: () => setGitLabPolicy(projectId, link.id, { policy, cel_filter: celFilter }),
    onSuccess: () =>
      queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) }),
  });
  const dirty =
    JSON.stringify(policy) !== JSON.stringify(link.policy) || celFilter !== (link.cel_filter ?? "");
  return (
    <div className="flex flex-col gap-2 border-t pt-2 text-sm">
      <p className="font-medium">Events</p>
      <div className="grid gap-1 sm:grid-cols-2">
        {POLICY_TOGGLES.map(({ key, label }) => (
          <label key={key} className="flex items-center gap-2">
            <Checkbox
              checked={policy[key]}
              onCheckedChange={(checked) =>
                setPolicy((current) => ({ ...current, [key]: checked === true }))
              }
              aria-label={`${label} for ${name}`}
            />
            <span>{label}</span>
          </label>
        ))}
      </div>
      <label className="flex flex-col gap-1">
        <span>CEL filter (optional)</span>
        <Textarea
          value={celFilter}
          onChange={(event) => setCelFilter(event.target.value)}
          placeholder={'"factory" in event.labels'}
          maxLength={4096}
          rows={2}
          aria-label={`CEL filter for ${name}`}
        />
        <span className="text-muted-foreground text-xs">
          Narrows which events come in, on top of the toggles. Confidential issues and the bot’s own
          notes are always skipped.
        </span>
      </label>
      {save.isError && (
        <p role="alert" className="text-destructive">
          {writeErrorMessage(save.error)}
        </p>
      )}
      <div>
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={!dirty}
          loading={save.isPending}
          onClick={() => save.mutate()}
          aria-label={`Save events for ${name}`}
        >
          Save events
        </Button>
      </div>
    </div>
  );
}

/** Service account token setup/rotation; the token is never shown back. */
function GitLabServiceAccountEditor({
  projectId,
  link,
  name,
  oauthSource,
}: {
  projectId: string;
  link: GitLabLink;
  name: string;
  oauthSource: "env" | "project" | "none";
}) {
  const [showPaste, setShowPaste] = useState(false);
  const pasteVisible = oauthSource === "none" || showPaste;
  const queryClient = useQueryClient();
  const [token, setToken] = useState("");
  const [expiry, setExpiry] = useState("");
  const [maintainerToken, setMaintainerToken] = useState("");
  const [botNotice, setBotNotice] = useState("");
  const account = link.service_account as NonNullable<GitLabLink["service_account"]>;
  const refresh = () =>
    queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
  const save = useMutation({
    mutationFn: () =>
      setGitLabServiceAccount(projectId, link.id, {
        token: token.trim(),
        ...(expiry ? { expires_at: Math.floor(new Date(expiry).getTime() / 1000) } : {}),
      }),
    onSuccess: async () => {
      setToken("");
      setExpiry("");
      await refresh();
    },
  });
  const remove = useMutation({
    mutationFn: () => removeGitLabServiceAccount(projectId, link.id),
    onSuccess: refresh,
  });
  const createBot = useMutation({
    mutationFn: () =>
      createGitLabBotToken(projectId, link.id, {
        maintainer_token: maintainerToken.trim(),
        ...(expiry ? { expires_at: Math.floor(new Date(expiry).getTime() / 1000) } : {}),
      }),
    onSuccess: async (result) => {
      setMaintainerToken("");
      setBotNotice(
        result.webhook_created_by === "failed"
          ? "Bot token created and saved. Webhook creation failed — use Create webhook in GitLab."
          : `Bot token created and saved; webhook ${result.webhook_created_by === "existing" ? "already existed" : `created with the ${result.webhook_created_by} token`}. Your maintainer token was not stored.`,
      );
      await refresh();
    },
  });
  const webhook = useMutation({
    mutationFn: () => createGitLabWebhook(projectId, link.id),
    onSuccess: refresh,
  });
  const connectOAuth = useMutation({
    mutationFn: () => startGitLabOAuth(projectId, link.id),
    onSuccess: (result) => window.location.assign(result.authorize_url),
  });
  return (
    <div className="flex flex-col gap-2 border-t pt-2 text-sm">
      <p className="font-medium">Service account</p>
      <p className="text-muted-foreground text-xs">
        {account.configured
          ? account.token_state === "needs_repair"
            ? `Token for ${account.bot_username ?? "the bot"} needs repair — rotate it below.`
            : `Configured as ${account.bot_username ?? "the bot"}${
                account.expires_at
                  ? `, expires ${new Date(account.expires_at * 1000).toLocaleDateString()}`
                  : ""
              }. Used for enrichment and outbound comments and labels.`
          : "Optional. A group access or service-user token (api scope) enables enrichment and outbound comments and labels as the bot."}
      </p>
      {pasteVisible && (
        <div className="grid gap-2 sm:grid-cols-2">
          <label className="flex flex-col gap-1">
            <span>{account.configured ? "Rotate token" : "Token"}</span>
            <Input
              type="password"
              value={token}
              onChange={(event) => setToken(event.target.value)}
              placeholder="glpat-…"
              maxLength={512}
              autoComplete="off"
              aria-label={`Service account token for ${name}`}
            />
          </label>
          <label className="flex flex-col gap-1">
            <span>Expiry (optional)</span>
            <Input
              type="date"
              value={expiry}
              onChange={(event) => setExpiry(event.target.value)}
              aria-label={`Token expiry for ${name}`}
            />
          </label>
        </div>
      )}
      {(save.isError ||
        remove.isError ||
        webhook.isError ||
        createBot.isError ||
        connectOAuth.isError) && (
        <p role="alert" className="text-destructive">
          {writeErrorMessage(
            save.error ?? remove.error ?? webhook.error ?? createBot.error ?? connectOAuth.error,
          )}
        </p>
      )}
      {botNotice && (
        <p role="status" className="text-muted-foreground text-xs">
          {botNotice}
        </p>
      )}
      <div className="flex flex-col gap-2 rounded-md border px-3 py-2">
        <p className="font-medium">Connect with GitLab OAuth</p>
        <p className="text-muted-foreground text-xs">
          Authorize in GitLab (api scope, Maintainer on the project). We create the factory-bot
          token and signing webhook, then discard your user token — it is never stored.
          {oauthSource === "env"
            ? " One-click Connect is enabled by your service owner."
            : oauthSource === "project"
              ? " Using this project's OAuth application (manage above)."
              : " No OAuth application configured yet; paste a token below."}
        </p>
        <div>
          <Button
            type="button"
            size="sm"
            loading={connectOAuth.isPending}
            onClick={() => connectOAuth.mutate()}
            aria-label={`Connect ${name} with GitLab OAuth`}
          >
            Connect with GitLab
          </Button>
          {oauthSource !== "none" && !pasteVisible && (
            <button
              type="button"
              className="ml-2 text-muted-foreground text-xs underline"
              onClick={() => setShowPaste(true)}
            >
              Use a token instead
            </button>
          )}
        </div>
      </div>
      {pasteVisible && (
        <div className="flex flex-col gap-2 rounded-md border px-3 py-2">
          <p className="font-medium">Create bot token for me</p>
          <p className="text-muted-foreground text-xs">
            Paste a one-time personal token (api scope, Maintainer on the GitLab project). We create
            a Developer bot token (expiry above, default one year) and the signing webhook, then
            discard your token — it is never stored. If your instance disables project access
            tokens, paste a token above instead.
          </p>
          <label className="flex flex-col gap-1">
            <span>Maintainer token (one-time)</span>
            <Input
              type="password"
              value={maintainerToken}
              onChange={(event) => setMaintainerToken(event.target.value)}
              placeholder="glpat-…"
              maxLength={512}
              autoComplete="off"
              aria-label={`Maintainer token for ${name}`}
            />
          </label>
          <div>
            <Button
              type="button"
              size="sm"
              disabled={maintainerToken.trim() === ""}
              loading={createBot.isPending}
              onClick={() => createBot.mutate()}
              aria-label={`Create bot token for ${name}`}
            >
              Create bot token for me
            </Button>
          </div>
        </div>
      )}
      {webhook.isSuccess && (
        <p role="status" className="text-muted-foreground text-xs">
          {webhook.data.created
            ? "Webhook created in GitLab."
            : "Webhook already exists in GitLab."}
        </p>
      )}
      <div className="flex flex-wrap gap-2">
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={token.trim() === ""}
          loading={save.isPending}
          onClick={() => save.mutate()}
          aria-label={`Save service account token for ${name}`}
        >
          {account.configured ? "Rotate token" : "Save token"}
        </Button>
        {account.configured && (
          <Button
            type="button"
            size="sm"
            variant="outline"
            loading={webhook.isPending}
            onClick={() => webhook.mutate()}
            aria-label={`Create webhook in GitLab for ${name}`}
          >
            Create webhook in GitLab
          </Button>
        )}
        {account.configured && (
          <Button
            type="button"
            size="sm"
            variant="outline"
            loading={remove.isPending}
            onClick={() => remove.mutate()}
            aria-label={`Remove service account token for ${name}`}
          >
            Remove token
          </Button>
        )}
      </div>
    </div>
  );
}

/** Result of returning from the GitLab OAuth callback redirect. */
function GitLabOAuthNotice() {
  const params = new URLSearchParams(window.location.search);
  const result = params.get("gitlab_oauth");
  const message = params.get("gitlab_oauth_message");
  if (!result || !message) return null;
  return (
    <p role={result === "ok" ? "status" : "alert"} className="text-sm">
      {message}
    </p>
  );
}

/** OAuth application credentials per GitLab instance; secret never shown back. */
function GitLabOAuthAppPanel({ projectId }: { projectId: string }) {
  const queryClient = useQueryClient();
  const [instanceUrl, setInstanceUrl] = useState("");
  const [clientId, setClientId] = useState("");
  const [clientSecret, setClientSecret] = useState("");
  const apps = useQuery({
    queryKey: factoryKeys.gitlabOAuthApps(projectId),
    queryFn: () => listGitLabOAuthApps(projectId),
    retry: false,
  });
  const refresh = () =>
    queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabOAuthApps(projectId) });
  const save = useMutation({
    mutationFn: () =>
      setGitLabOAuthApp(projectId, {
        instance_url: instanceUrl.trim(),
        client_id: clientId.trim(),
        client_secret: clientSecret,
      }),
    onSuccess: async () => {
      setClientSecret("");
      await refresh();
    },
  });
  const remove = useMutation({
    mutationFn: (instance: string) => removeGitLabOAuthApp(projectId, instance),
    onSuccess: refresh,
  });
  const redirectUri =
    apps.data?.redirect_uri ??
    `${window.location.origin}${getApiBasePath()}/v1/projects/${encodeURIComponent(projectId)}/gitlab/oauth/callback`;
  const envConfigured = apps.data?.env?.configured === true;
  const envRedirectUri =
    apps.data?.env_redirect_uri ??
    `${window.location.origin}${getApiBasePath()}/v1/gitlab/oauth/callback`;
  return (
    <div className="flex flex-col gap-2 rounded-md border px-3 py-2 text-sm">
      <p className="font-medium">GitLab OAuth application</p>
      {envConfigured ? (
        <p className="text-muted-foreground text-xs">
          One-click Connect is enabled by your service owner
          {apps.data?.env.instance_url ? ` for ${apps.data.env.instance_url}` : ""}. Factory users
          just click Connect with GitLab; the project application below is only a fallback for other
          instances.
        </p>
      ) : (
        <p className="text-muted-foreground text-xs">
          Register an application in GitLab (Admin or group Settings → Applications, scope api) with
          this redirect URI, then save its credentials here. Maintainers can then Connect with
          GitLab instead of pasting a token. The secret is stored sealed and never shown back.
        </p>
      )}
      <label className="flex flex-col gap-1">
        <span>Redirect URI</span>
        <Input readOnly value={redirectUri} onFocus={(event) => event.target.select()} />
      </label>
      {(apps.data?.data ?? []).map((app) => (
        <div key={app.instance_url} className="flex items-center justify-between gap-2">
          <span className="truncate text-xs">
            {app.instance_url} · client {app.client_id} · configured
          </span>
          <Button
            type="button"
            size="sm"
            variant="outline"
            loading={remove.isPending}
            onClick={() => remove.mutate(app.instance_url)}
            aria-label={`Remove OAuth app for ${app.instance_url}`}
          >
            Remove
          </Button>
        </div>
      ))}
      <div className="grid gap-2 sm:grid-cols-3">
        <label className="flex flex-col gap-1">
          <span>OAuth instance URL</span>
          <Input
            value={instanceUrl}
            onChange={(event) => setInstanceUrl(event.target.value)}
            placeholder="https://gitlab.example.com"
            maxLength={300}
            aria-label="OAuth app instance URL"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span>Client ID</span>
          <Input
            value={clientId}
            onChange={(event) => setClientId(event.target.value)}
            maxLength={300}
            autoComplete="off"
            aria-label="OAuth app client ID"
          />
        </label>
        <label className="flex flex-col gap-1">
          <span>Client secret</span>
          <Input
            type="password"
            value={clientSecret}
            onChange={(event) => setClientSecret(event.target.value)}
            maxLength={512}
            autoComplete="off"
            aria-label="OAuth app client secret"
          />
        </label>
      </div>
      {(save.isError || remove.isError) && (
        <p role="alert" className="text-destructive">
          {writeErrorMessage(save.error ?? remove.error)}
        </p>
      )}
      <div>
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={!instanceUrl.trim() || !clientId.trim() || !clientSecret}
          loading={save.isPending}
          onClick={() => save.mutate()}
        >
          Save OAuth application
        </Button>
      </div>
      {!envConfigured && <FactoryGitLabOwnerBreadcrumb redirectUri={envRedirectUri} />}
    </div>
  );
}
