// Channels shows decisions (live rules act) and edits intake YAML.
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import * as factoryApi from "@/lib/factoryApi";
import { FactoryProjectChannels } from "./FactoryProjectChannels";

vi.mock("@/lib/factoryApi", async (importOriginal) => ({
  ...(await importOriginal<typeof factoryApi>()),
  listChannelEvents: vi.fn(async () => ({
    items: [
      {
        source: "gitlab",
        external_id: "delivery-1",
        entity_key: "gitlab:pipeline:9",
        type: "pipeline_failed",
        actor: "factory-bot",
        decision: "would_route" as const,
        reason: "mode_observe",
        rule: "factory-ci",
        config_version: 0,
        created_at: 1797000000,
        event: { kind: "pipeline", iid: 9, url: "", title: "", status: "failed", failed_jobs: [] },
      },
    ],
    next_offset: null,
    dropped_count: 3,
    observe_only: false,
  })),
  getChannelIntake: vi.fn(async () => ({
    yaml: "version: 1\nintake:\n  gitlab: {}\n",
    version: 0,
    has_previous: false,
    observe_only: false,
  })),
  putChannelIntake: vi.fn(async () => ({ yaml: "", version: 1, observe_only: false })),
  listChannelOutbox: vi.fn(async () => ({
    mode: "draft",
    items: [
      {
        id: "row-1",
        ticket_id: "ticket-1",
        binding_id: "binding-1",
        kind: "issue",
        entity_number: 7,
        url: "https://gitlab.example.com/group/project/-/issues/7",
        body: "Thanks, looking into it.",
        original_body: "Thanks, looking into it.",
        edited: false,
        actor_role: "lead",
        state: "pending_draft",
        mode: "draft",
        attempts: 0,
        next_retry_at: null,
        last_error: null,
        approved_by: null,
        note_url: null,
        created_at: 1797000000,
      },
    ],
  })),
  approveChannelOutbox: vi.fn(async () => ({
    id: "row-1",
    kind: "issue",
    entity_number: 7,
    state: "sent",
    last_error: null,
  })),
  rejectChannelOutbox: vi.fn(async () => ({ id: "row-1", state: "rejected" })),
  listGitLabLinks: vi.fn(async () => ({
    data: [
      {
        id: "binding-1",
        instance_url: "https://gitlab.example.com",
        gitlab_project_id: 42,
        project_path: "group/project",
        state: "active",
        linked_at: 1797000000,
        last_delivery_at: 1797000100,
        service_account: {
          configured: true,
          bot_username: "factory-bot",
          expires_at: null,
          token_state: "ok",
        },
      },
    ],
    next_cursor: null,
  })),
  listGitLabOAuthApps: vi.fn(async () => ({
    data: [],
    redirect_uri: "https://x/v1/projects/project-1/gitlab/oauth/callback",
    env: { configured: false, instance_url: null, default_instance_url: "https://gitlab.example.com" },
    env_redirect_uri: "https://x/v1/gitlab/oauth/callback",
  })),
  checkGitLabChannelHealth: vi.fn(async () => ({
    binding_id: "binding-1",
    ok: false,
    checked_at: 1797000200,
    checks: [
      { name: "bot_token", ok: true, detail: "Bot factory-bot valid." },
      { name: "webhook", ok: false, detail: "No webhook points at this channel receiver." },
      {
        name: "merge_gate",
        ok: null,
        detail:
          "Merge-gate prerequisite unknown. Protected branch + human approval in GitLab is the merge-gate prerequisite. Channels has no merge transition.",
      },
    ],
    bot_username: "factory-bot",
    bot_expiry_days: null,
    webhook_url: "https://x/hook",
    last_delivery_at: 1797000100,
    recent_failures: 0,
    oauth_available: false,
  })),
  repairGitLabChannel: vi.fn(async () => ({
    binding_id: "binding-1",
    ok: true,
    checked_at: 1797000200,
    checks: [{ name: "webhook", ok: true, detail: "Webhook exists." }],
    steps: [
      { name: "webhook", ok: true, action: "webhook_created", detail: "Webhook created in GitLab with signing token." },
    ],
    bot_username: "factory-bot",
    bot_expiry_days: null,
    webhook_url: "https://x/hook",
    last_delivery_at: 1797000100,
    recent_failures: 0,
    oauth_available: false,
  })),
  linkGitLabProject: vi.fn(async () => ({
    id: "binding-2",
    instance_url: "https://gitlab.example.com",
    gitlab_project_id: 43,
    project_path: "group/other",
    state: "starting",
    linked_at: null,
    last_delivery_at: null,
    webhook_secret: "whsec_dGVzdA==",
  })),
  testChannelIntake: vi.fn(async () => ({
    tested: 1,
    would_route: 1,
    dropped: 0,
    coalesced: 0,
    changed: 0,
  })),
}));

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("FactoryProjectChannels", () => {
  it("shows the stream and opens the intake editor", async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <FactoryProjectChannels projectId="project-1" active canManage />
      </QueryClientProvider>,
    );
    expect(await screen.findByText("factory-ci")).toBeTruthy();
    expect(screen.getByText(/live rules act once/)).toBeTruthy();
    expect(screen.getByText(/Dropped noise: 3/)).toBeTruthy();
    expect(await screen.findByText(/Outbound replies · mode draft/)).toBeTruthy();
    expect(screen.getByLabelText("Reply draft for issue 7")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Approve and send" }));
    await waitFor(() => expect(screen.getByText(/Reply sent to issue 7/)).toBeTruthy());
    expect(await screen.findByText(/bot configured \(factory-bot\)/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Check channel health/ }));
    expect(await screen.findByText(/✗ webhook: No webhook/)).toBeTruthy();
    expect(screen.getByText(/\? merge_gate: Merge-gate prerequisite unknown/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Repair channel/ }));
    expect(await screen.findByText(/repair webhook: Webhook created/)).toBeTruthy();
    expect(screen.getByText("Manage in Connections")).toBeTruthy();
    // Wizard: source (later sources disabled) -> repo -> connect.
    fireEvent.click(screen.getByRole("button", { name: "+ New channel" }));
    expect(await screen.findByText("New channel")).toBeTruthy();
    expect(screen.getByRole("button", { name: /Slack — later/ })).toBeDisabled();
    expect(screen.getByRole("button", { name: /Custom webhook mapper — later/ })).toBeDisabled();
    fireEvent.click(screen.getByRole("button", { name: /GitLab — merge requests/ }));
    // Env default instance prefills; user can override it.
    expect(screen.getByLabelText("Wizard instance URL")).toHaveValue(
      "https://gitlab.example.com",
    );
    fireEvent.change(screen.getByLabelText("Wizard instance URL"), {
      target: { value: "https://gitlab.com" },
    });
    fireEvent.change(screen.getByLabelText("Wizard GitLab project ID"), {
      target: { value: "43" },
    });
    fireEvent.change(screen.getByLabelText("Wizard repo path"), {
      target: { value: "group/other" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Link repo" }));
    expect(await screen.findByText(/Connect the bot/)).toBeTruthy();
    expect(factoryApi.linkGitLabProject).toHaveBeenCalledWith(
      "project-1",
      expect.objectContaining({ instance_url: "https://gitlab.com" }),
    );
    expect(screen.queryByRole("button", { name: "Connect with GitLab" })).not.toBeTruthy();
    expect(screen.getByLabelText("Wizard maintainer token")).toBeTruthy();
    const breadcrumb = screen.getByRole("button", {
      name: /For Omnigent service owner: enable one-click OAuth/,
    });
    expect(breadcrumb).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByText(/OMNIGENT_GITLAB_OAUTH_CLIENT_ID/)).not.toBeTruthy();
    fireEvent.click(breadcrumb);
    expect(breadcrumb).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByText(/OMNIGENT_GITLAB_OAUTH_CLIENT_ID/)).toBeTruthy();
    expect(screen.getByText(/https:\/\/x\/v1\/gitlab\/oauth\/callback/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Copy instructions" })).toBeTruthy();
    expect(screen.getByLabelText("Wizard bot token")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Next" }));
    expect(await screen.findByText(/Observe-first defaults/)).toBeTruthy();
    expect(screen.getAllByText(/factory-ci/).length).toBeGreaterThan(1);
    fireEvent.click(screen.getByRole("button", { name: "Next" }));
    expect(await screen.findByRole("button", { name: "Send signed test delivery" })).toBeTruthy();
    expect(screen.getByText(/inert synthetic signed delivery/)).toBeTruthy();
    expect(screen.queryByText(/Channel is live/)).not.toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Done" }));
    fireEvent.click(screen.getByRole("button", { name: "Edit intake" }));
    expect(await screen.findByLabelText("Intake YAML")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Test vs last 100" }));
    await waitFor(() => expect(screen.getByText(/would route 1/)).toBeTruthy());
  });
});
