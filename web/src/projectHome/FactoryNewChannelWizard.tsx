// New channel wizard: link a GitLab repo, connect bot/webhook, preview
// observe-first intake defaults, and prove a signed delivery lands.
// GitLab only for now; multiple GitLab channels per Factory project.

import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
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
  GitLabInstancePicker,
  PUBLIC_GITLAB_URL,
  gitLabInstanceKindForUrl,
  type GitLabInstanceKind,
} from "@/components/GitLabInstancePicker";
import { getApiBasePath } from "@/lib/basePath";
import { authenticatedFetch } from "@/lib/identity";
import { FactoryGitLabOwnerBreadcrumb } from "./FactoryGitLabOwnerBreadcrumb";
import {
  checkGitLabChannelHealth,
  createGitLabBotToken,
  createGitLabWebhook,
  factoryKeys,
  getChannelIntake,
  linkGitLabProject,
  gitlabOAuthSource,
  listGitLabOAuthApps,
  putChannelIntake,
  setGitLabServiceAccount,
  startGitLabOAuth,
  writeErrorMessage,
  type GitLabLink,
} from "@/lib/factoryApi";

export const DEFAULT_INTAKE_YAML = `version: 1
intake:
  gitlab:
    pipeline_failed:
      name: factory-ci
      mode: observe
      when: "mr.tracked && !mr.draft"
      do: Keep factory MRs green. Human merges.
    issue_opened:
      mode: observe
      do: Triage with external_ref. Lead decides ticket.
`;

const STEPS = ["Source", "Repo", "Connect", "Intake defaults", "Test delivery"] as const;

async function signedTestDelivery(
  projectId: string,
  link: GitLabLink,
  secret: string,
): Promise<void> {
  const body = JSON.stringify({
    // Inert marker: server drops synthetic tests before any rule acts.
    channel_test: true,
    object_kind: "issue",
    user: { username: "channel-wizard" },
    project: { id: link.gitlab_project_id },
    labels: [],
    object_attributes: {
      iid: 1,
      action: "open",
      title: "Channel wizard test delivery",
      description: "Synthetic signed test from the New channel wizard.",
      url: `${link.instance_url}/${link.project_path ?? ""}/-/issues/1`,
      confidential: false,
    },
  });
  const id = `wizard-${Date.now()}`;
  const timestamp = String(Math.floor(Date.now() / 1000));
  const keyBytes = Uint8Array.from(atob(secret.replace(/^whsec_/, "")), (c) => c.charCodeAt(0));
  const key = await crypto.subtle.importKey(
    "raw",
    keyBytes,
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const signature = await crypto.subtle.sign(
    "HMAC",
    key,
    new TextEncoder().encode(`${id}.${timestamp}.${body}`),
  );
  const encoded = btoa(String.fromCharCode(...new Uint8Array(signature)));
  const response = await authenticatedFetch(
    `${getApiBasePath()}/v1/projects/${encodeURIComponent(projectId)}/gitlab/webhooks/${link.id}`,
    {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "webhook-id": id,
        "webhook-timestamp": timestamp,
        "webhook-signature": `v1,${encoded}`,
      },
      body,
    },
  );
  if (!response.ok) throw new Error(`Test delivery refused (${response.status})`);
}

export function FactoryNewChannelWizard({
  projectId,
  open,
  onOpenChange,
  onCreated,
  onFinished,
}: {
  projectId: string;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onCreated?: (linkId: string) => void;
  onFinished?: (linkId: string) => void;
}) {
  const queryClient = useQueryClient();
  const [step, setStep] = useState(0);
  const [instanceKind, setInstanceKind] = useState<GitLabInstanceKind>("public");
  const [selfManagedUrl, setSelfManagedUrl] = useState("");
  const instanceTouched = useRef(false);
  const [gitlabProjectId, setGitlabProjectId] = useState("");
  const [projectPath, setProjectPath] = useState("");
  const [allowPrivate, setAllowPrivate] = useState(false);
  const [link, setLink] = useState<GitLabLink | null>(null);
  const [maintainerToken, setMaintainerToken] = useState("");
  const [botToken, setBotToken] = useState("");
  const [notice, setNotice] = useState<string | null>(null);
  const [tested, setTested] = useState(false);
  const [showPaste, setShowPaste] = useState(false);
  const [oauthFailed, setOauthFailed] = useState(false);

  const apps = useQuery({
    queryKey: factoryKeys.gitlabOAuthApps(projectId),
    queryFn: () => listGitLabOAuthApps(projectId),
    enabled: open,
    retry: false,
  });
  const intake = useQuery({
    queryKey: [...factoryKeys.channels(projectId), "intake"],
    queryFn: () => getChannelIntake(projectId),
    enabled: open,
    retry: false,
  });
  // Each open starts a fresh channel, so adding a second repo never
  // reuses the previous link or step.
  useEffect(() => {
    if (!open) return;
    setStep(0);
    setGitlabProjectId("");
    setProjectPath("");
    setAllowPrivate(false);
    instanceTouched.current = false;
    setInstanceKind("public");
    setSelfManagedUrl("");
    setLink(null);
    setMaintainerToken("");
    setBotToken("");
    setNotice(null);
    setTested(false);
    setShowPaste(false);
    setOauthFailed(false);
  }, [open]);
  // Prefill the service owner's default instance; user override wins.
  useEffect(() => {
    const fallback = apps.data?.env.default_instance_url;
    if (fallback && !instanceTouched.current) {
      setInstanceKind(gitLabInstanceKindForUrl(fallback));
      if (gitLabInstanceKindForUrl(fallback) === "self-managed") setSelfManagedUrl(fallback);
    }
  }, [apps.data?.env.default_instance_url]);
  const instanceUrl = instanceKind === "public" ? PUBLIC_GITLAB_URL : selfManagedUrl.trim();
  const oauthSource = gitlabOAuthSource(apps.data, instanceUrl);
  const oauthReady = oauthSource !== "none";
  const pasteVisible = !oauthReady || showPaste || oauthFailed;
  const invalidate = () => {
    void queryClient.invalidateQueries({ queryKey: factoryKeys.channels(projectId) });
    void queryClient.invalidateQueries({ queryKey: factoryKeys.gitlabLinks(projectId) });
  };
  const fail = (error: unknown) => setNotice(writeErrorMessage(error));

  const createLink = useMutation({
    mutationFn: () =>
      linkGitLabProject(projectId, {
        instance_url: instanceUrl,
        gitlab_project_id: Number(gitlabProjectId),
        ...(projectPath.trim() ? { project_path: projectPath.trim() } : {}),
        ...(instanceKind === "self-managed" && allowPrivate
          ? { allow_private_instance: true }
          : {}),
      }),
    onSuccess: (created) => {
      setLink(created);
      onCreated?.(created.id);
      setNotice(null);
      setStep(2);
      invalidate();
    },
    onError: fail,
  });
  const connectOAuth = useMutation({
    mutationFn: () => startGitLabOAuth(projectId, link?.id ?? ""),
    onSuccess: (result) => window.location.assign(result.authorize_url),
    onError: (error) => {
      // Stay on Connect with the paste fallback expanded.
      setOauthFailed(true);
      fail(error);
    },
  });
  const createBot = useMutation({
    mutationFn: () =>
      createGitLabBotToken(projectId, link?.id ?? "", {
        maintainer_token: maintainerToken.trim(),
      }),
    onSuccess: (result) => {
      setMaintainerToken("");
      setLink((prev) => ({
        ...result,
        webhook_secret: result.webhook_secret ?? prev?.webhook_secret,
      }));
      setNotice(
        `Bot token created; webhook ${result.webhook_created_by}. Your maintainer token was not stored.`,
      );
      invalidate();
    },
    onError: fail,
  });
  const saveBot = useMutation({
    mutationFn: async () => {
      const saved = await setGitLabServiceAccount(projectId, link?.id ?? "", {
        token: botToken.trim(),
      });
      await createGitLabWebhook(projectId, link?.id ?? "").catch(() => null);
      return saved;
    },
    onSuccess: (saved) => {
      setBotToken("");
      setLink((prev) => ({
        ...saved,
        webhook_secret: saved.webhook_secret ?? prev?.webhook_secret,
      }));
      setNotice("Bot token saved; webhook creation attempted.");
      invalidate();
    },
    onError: fail,
  });
  const applyDefaults = useMutation({
    mutationFn: () => putChannelIntake(projectId, DEFAULT_INTAKE_YAML, false),
    onSuccess: (saved) => {
      setNotice(`Intake defaults saved as v${saved.version} (observe). Edit anytime.`);
      invalidate();
    },
    onError: fail,
  });
  const testDelivery = useMutation({
    mutationFn: async () => {
      if (!link?.webhook_secret) throw new Error("No signing secret in this session");
      await signedTestDelivery(projectId, link, link.webhook_secret);
      // Synthetic delivery only proves receiver + signing; gate the
      // success state on channel health (bot + real GitLab webhook).
      return checkGitLabChannelHealth(projectId, link.id);
    },
    onSuccess: (health) => {
      if (health.ok) {
        setTested(true);
        setNotice(
          "Signed synthetic test accepted and health checks pass. " +
            "Send a test from GitLab (Settings → Webhooks → Test) to prove the real webhook.",
        );
      } else {
        const failing = health.checks.filter((check) => check.ok === false);
        setNotice(
          "Synthetic test reached the receiver, but channel health fails: " +
            failing.map((check) => `${check.name} — ${check.detail}`).join(" "),
        );
      }
      invalidate();
    },
    onError: fail,
  });

  const repoValid =
    instanceUrl.trim() !== "" &&
    Number.isInteger(Number(gitlabProjectId)) &&
    Number(gitlabProjectId) > 0;

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-2xl">
        <DialogHeader>
          <DialogTitle>New channel</DialogTitle>
          <DialogDescription>
            Step {step + 1} of {STEPS.length}: {STEPS[step]}
          </DialogDescription>
          <ol aria-label="Wizard steps" className="mt-2 flex items-center gap-1">
            {STEPS.map((label, index) => (
              <li key={label} className="flex min-w-0 flex-1 items-center gap-1">
                <span
                  aria-current={index === step ? "step" : undefined}
                  title={label}
                  className={`h-1 flex-1 rounded-full ${index <= step ? "bg-foreground" : "bg-muted"}`}
                />
              </li>
            ))}
          </ol>
          <p className="text-muted-foreground mt-1 hidden justify-between text-[11px] sm:flex">
            {STEPS.map((label, index) => (
              <span key={label} className={index === step ? "text-foreground font-medium" : ""}>
                {label}
              </span>
            ))}
          </p>
        </DialogHeader>

        {step === 0 && (
          <div className="flex flex-col gap-2 text-sm">
            <button
              type="button"
              aria-label="GitLab — merge requests, work items, pipelines"
              onClick={() => setStep(1)}
              className="border-border hover:border-foreground/40 flex items-center gap-3 rounded-lg border p-3 text-left transition-colors"
            >
              <span className="min-w-0 flex-1">
                <span className="block font-medium">GitLab</span>
                <span className="text-muted-foreground block text-xs">
                  Merge requests, work items, pipelines
                </span>
              </span>
              <span aria-hidden className="text-muted-foreground">
                →
              </span>
            </button>
            <p className="text-muted-foreground text-xs">
              Multiple GitLab channels are allowed. Intake rules are shared across channels; live
              rules pipe events to Lead, who decides whether to create a ticket.
            </p>
          </div>
        )}

        {step === 1 && (
          <div className="flex flex-col gap-3 text-sm">
            <div className="grid gap-2 sm:grid-cols-2">
              <label className="flex flex-col gap-1">
                <span>GitLab project ID</span>
                <Input
                  value={gitlabProjectId}
                  onChange={(event) => setGitlabProjectId(event.target.value)}
                  inputMode="numeric"
                  aria-label="Wizard GitLab project ID"
                />
              </label>
              <label className="flex flex-col gap-1">
                <span>Repo path group/project (optional)</span>
                <Input
                  value={projectPath}
                  onChange={(event) => setProjectPath(event.target.value)}
                  placeholder="group/project"
                  aria-label="Wizard repo path"
                />
              </label>
            </div>
            <GitLabInstancePicker
              name="wizard-instance-kind"
              kind={instanceKind}
              onKindChange={(kind) => {
                instanceTouched.current = true;
                setInstanceKind(kind);
              }}
              selfManagedUrl={selfManagedUrl}
              onSelfManagedUrlChange={(url) => {
                instanceTouched.current = true;
                setSelfManagedUrl(url);
              }}
              allowPrivate={allowPrivate}
              onAllowPrivateChange={setAllowPrivate}
              urlLabel="Wizard instance URL"
              privateLabel="Wizard allow private instance"
            />
          </div>
        )}

        {step === 2 && link && (
          <div className="flex flex-col gap-3 text-sm">
            <p>
              Linked {link.project_path ?? `project ${link.gitlab_project_id}`}. Connect the bot and
              signed webhook:
            </p>
            <p className="text-muted-foreground text-xs">
              Signing secret: we create the webhook and its secret for you.
            </p>
            {oauthReady && (
              <div className="flex flex-col gap-2 rounded-md border px-3 py-2">
                <p className="font-medium">Connect with GitLab</p>
                <p className="text-muted-foreground text-xs">
                  Authorize in GitLab; we mint the bot + webhook and discard your user token.
                  {oauthSource === "project" ? " Using this project's OAuth application." : ""}
                </p>
                <div className="flex items-center gap-2">
                  <Button
                    size="sm"
                    loading={connectOAuth.isPending}
                    onClick={() => connectOAuth.mutate()}
                  >
                    Connect with GitLab
                  </Button>
                  {!pasteVisible && (
                    <button
                      type="button"
                      className="text-muted-foreground text-xs underline"
                      onClick={() => setShowPaste(true)}
                    >
                      Use a token instead
                    </button>
                  )}
                </div>
                {oauthFailed && (
                  <p role="alert" className="text-destructive text-xs">
                    OAuth connect failed — paste a token below instead; the repo link is kept.
                  </p>
                )}
              </div>
            )}
            {pasteVisible && (
              <>
                <div className="flex flex-col gap-2 rounded-md border px-3 py-2">
                  <p className="font-medium">Paste maintainer token (one-time)</p>
                  <p className="text-muted-foreground text-xs">
                    Used once to create the bot + webhook; your maintainer token is not stored.
                    The bot stays a Developer on the repo.
                  </p>
                  <Input
                    type="password"
                    value={maintainerToken}
                    onChange={(event) => setMaintainerToken(event.target.value)}
                    placeholder="glpat-…"
                    autoComplete="off"
                    aria-label="Wizard maintainer token"
                  />
                  <div>
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={!maintainerToken.trim()}
                      loading={createBot.isPending}
                      onClick={() => createBot.mutate()}
                    >
                      Create bot + webhook
                    </Button>
                  </div>
                </div>
                <div className="flex flex-col gap-2 rounded-md border px-3 py-2">
                  <p className="font-medium">Paste bot token</p>
                  <Input
                    type="password"
                    value={botToken}
                    onChange={(event) => setBotToken(event.target.value)}
                    placeholder="glpat-…"
                    autoComplete="off"
                    aria-label="Wizard bot token"
                  />
                  <div>
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={!botToken.trim()}
                      loading={saveBot.isPending}
                      onClick={() => saveBot.mutate()}
                    >
                      Save bot token
                    </Button>
                  </div>
                </div>
              </>
            )}
            {oauthSource === "none" && apps.data && (
              <FactoryGitLabOwnerBreadcrumb redirectUri={apps.data.env_redirect_uri} />
            )}
          </div>
        )}

        {step === 3 && (
          <div className="flex flex-col gap-2 text-sm">
            <p>
              Observe-first defaults: factory-ci on tracked red pipelines, issue triage by Lead.
              Nothing acts until you flip a rule live.
            </p>
            <pre className="max-h-64 overflow-auto rounded-md border p-3 font-mono text-xs">
              {DEFAULT_INTAKE_YAML}
            </pre>
            {intake.data && intake.data.version > 0 ? (
              <p className="text-muted-foreground text-xs">
                Intake v{intake.data.version} already saved — defaults not applied over it. Use Edit
                intake after.
              </p>
            ) : (
              <div>
                <Button
                  size="sm"
                  variant="outline"
                  loading={applyDefaults.isPending}
                  onClick={() => applyDefaults.mutate()}
                >
                  Apply observe defaults
                </Button>
              </div>
            )}
          </div>
        )}

        {step === 4 && (
          <div className="flex flex-col gap-2 text-sm">
            {tested ? (
              <p role="status">
                Synthetic test in the stream (inert, no rule acted) and health checks pass. Confirm
                with a real GitLab webhook test before relying on it.
              </p>
            ) : link?.webhook_secret ? (
              <>
                <p>
                  Send an inert synthetic signed delivery through the receiver. It proves signing
                  only — no rule acts, and it does not prove GitLab's webhook is configured; health
                  checks run right after.
                </p>
                <div>
                  <Button
                    size="sm"
                    loading={testDelivery.isPending}
                    onClick={() => testDelivery.mutate()}
                  >
                    Send signed test delivery
                  </Button>
                </div>
              </>
            ) : (
              <p>
                This link already existed, so its signing secret is not shown again. Send a test
                delivery from GitLab (Settings → Webhooks → Test) and watch the stream, or repair
                the link in Connections to re-issue the secret.
              </p>
            )}
          </div>
        )}

        {notice && <p className="text-sm">{notice}</p>}
        <DialogFooter>
          {step > 0 && (
            <Button variant="outline" onClick={() => setStep(step - 1)}>
              Back
            </Button>
          )}
          {step === 1 && (
            <Button
              disabled={!repoValid}
              loading={createLink.isPending}
              onClick={() => createLink.mutate()}
            >
              Link repo
            </Button>
          )}
          {step > 1 && step < STEPS.length - 1 && (
            <Button onClick={() => setStep(step + 1)}>Next</Button>
          )}
          {step === STEPS.length - 1 && (
            <Button
              onClick={() => {
                onOpenChange(false);
                if (link) onFinished?.(link.id);
              }}
            >
              Done
            </Button>
          )}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
