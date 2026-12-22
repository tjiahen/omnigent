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
        binding_id: "binding-1",
        external_id: "delivery-1",
        entity_key: "gitlab:pipeline:9",
        type: "pipeline_failed",
        actor: "factory-bot",
        decision: "would_route" as const,
        reason: "mode_observe",
        rule: "factory-ci",
        config_version: 0,
        created_at: 1797000000,
        action: "lead_forward",
        event: {
          entity_kind: "pipeline",
          entity_number: 9,
          url: "https://gitlab.example.com/group/project/-/pipelines/123",
          title: "Fix the thing",
          status: "failed",
          failed_jobs: ["unit"],
          run_id: 123,
        },
      },
    ],
    next_offset: null,
    dropped_count: 3,
    observe_only: false,
  })),
  getChannelIntake: vi.fn(async () => ({
    yaml: "version: 1\nautomations: {}\n",
    version: 0,
    has_previous: false,
    observe_only: false,
  })),
  putChannelIntake: vi.fn(async () => ({ yaml: "", version: 1, observe_only: false })),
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
      {
        id: "binding-2",
        instance_url: "https://gitlab.example.com",
        gitlab_project_id: 43,
        project_path: "group/other",
        state: "starting",
        linked_at: 1797000000,
        last_delivery_at: null,
        service_account: {
          configured: false,
          bot_username: null,
          expires_at: null,
          token_state: null,
        },
      },
    ],
    next_cursor: null,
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
  })),
  repairGitLabChannel: vi.fn(async () => ({
    binding_id: "binding-1",
    ok: true,
    checked_at: 1797000200,
    checks: [{ name: "webhook", ok: true, detail: "Webhook exists." }],
    steps: [
      {
        name: "webhook",
        ok: true,
        action: "webhook_created",
        detail: "Webhook created in GitLab with signing token.",
      },
    ],
    bot_username: "factory-bot",
    bot_expiry_days: null,
    webhook_url: "https://x/hook",
    last_delivery_at: 1797000100,
    recent_failures: 0,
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
  listProjectGitLabSubgroups: vi.fn(async () => ({
    data: [
      {
        id: "subgroup-1",
        instance_url: "https://gitlab.example.com",
        group_id: 7,
        group_path: "innersource",
        state: "connected",
        bot_username: "factory-bot",
        bot_scope: "subgroup",
        min_access_level: 30,
        min_access_label: "Developer",
        expires_at: null,
        last_delivery_at: null,
        webhook_configured: true,
        identity_linked: false,
      },
    ],
    env: { default_instance_url: null },
    is_admin: false,
    admin_breadcrumb: "Ask an Omnigent admin to connect the GitLab subgroup.",
  })),
  startGitLabIdentityOAuth: vi.fn(async () => ({
    authorize_url: "https://gitlab.example.com/oauth/authorize?state=x",
    app_source: "group",
    scope: "read_api read_user",
  })),
  listMaintainerRepos: vi.fn(async () => ({
    data: [
      {
        gitlab_project_id: 44,
        project_path: "innersource/new-repo",
        access_level: 40,
        selected: false,
      },
    ],
    empty_detail: null,
  })),
  selectSubgroupRepos: vi.fn(async () => ({
    data: [
      {
        id: "binding-3",
        instance_url: "https://gitlab.example.com",
        gitlab_project_id: 44,
        project_path: "innersource/new-repo",
        state: "starting",
        ingress: "subgroup",
        linked_at: null,
        last_delivery_at: null,
      },
    ],
  })),
  testChannelIntake: vi.fn(async () => ({
    tested: 1,
    would_route: 1,
    dropped: 0,
    coalesced: 0,
    changed: 0,
  })),
  unlinkGitLabProject: vi.fn(async () => ({
    id: "binding-1",
    disabled: true,
    webhook_removed: true,
  })),
}));

const link = (overrides: Record<string, unknown> = {}) => ({
  id: "binding-1",
  instance_url: "https://gitlab.example.com",
  gitlab_project_id: 42,
  project_path: "group/project",
  state: "active",
  ingress: "repo",
  linked_at: 1797000000,
  last_delivery_at: 1797000100,
  service_account: {
    configured: true,
    bot_username: "factory-bot",
    expires_at: null,
    token_state: "ok",
  },
  ...overrides,
});

function renderChannels() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={client}>
      <FactoryProjectChannels projectId="project-1" active canManage />
    </QueryClientProvider>,
  );
}

async function openChannelActions() {
  fireEvent.pointerDown(await screen.findByRole("button", { name: "Channel actions" }), {
    button: 0,
  });
}

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("FactoryProjectChannels", () => {
  it("shows channel switcher, section rail and readable stream", async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <FactoryProjectChannels projectId="project-1" active canManage />
      </QueryClientProvider>,
    );
    // Top switcher (repo + status) and Add channel stay available with
    // multiple GitLab channels linked.
    const switcher = await screen.findByLabelText("Switch channel");
    expect(switcher.textContent).toContain("group/project");
    expect(switcher.textContent).toContain("active");
    // Setup form is not on the page: Add repo opens the wizard popup.
    expect(screen.queryByLabelText("Developer token for subgroup repos")).not.toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Add repo" }));
    expect(await screen.findByRole("dialog", { name: "Add repo" })).toBeTruthy();
    expect(await screen.findByText(/Connected · innersource/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Connect GitLab" })).toBeTruthy();
    expect(screen.getByRole("button", { name: "Connect a single repo →" })).toBeTruthy();
    // Maintainer token is a hidden fallback link, not the primary ask.
    expect(screen.queryByLabelText("Developer token for subgroup repos")).not.toBeTruthy();
    expect(screen.queryByLabelText("Search repos you maintain")).not.toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Use a maintainer token instead" }));
    fireEvent.change(screen.getByLabelText("Developer token for subgroup repos"), {
      target: { value: "maintainer-secret" },
    });
    expect(await screen.findByText("innersource/new-repo")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Search repos you maintain"), {
      target: { value: "missing" },
    });
    expect(screen.queryByText("innersource/new-repo")).not.toBeTruthy();
    fireEvent.change(screen.getByLabelText("Search repos you maintain"), {
      target: { value: "new-repo" },
    });
    fireEvent.click(screen.getByLabelText("Select innersource/new-repo"));
    fireEvent.click(screen.getByRole("button", { name: "Add selected" }));
    expect(await screen.findByText(/Using default observe intake rules/)).toBeTruthy();
    expect(screen.queryByRole("dialog", { name: "Add repo" })).not.toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Add repo" }));
    fireEvent.click(await screen.findByRole("button", { name: "Connect a single repo →" }));
    expect(await screen.findByText("New channel")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Close" }));
    expect(factoryApi.listChannelEvents).toHaveBeenCalledWith("project-1", null, "binding-1");
    expect(screen.getAllByText(/Slack/).length).toBeGreaterThan(0);
    // Readable stream: plain event, pipeline id + MR, would-wake decision.
    expect(await screen.findByText("Pipeline failed")).toBeTruthy();
    expect(screen.getByText("Pipeline #123 · MR !9")).toBeTruthy();
    expect(screen.getByText("Would wake Lead")).toBeTruthy();
    expect(screen.getByText(/Observe mode/)).toBeTruthy();
    expect(screen.getByText(/Dropped noise: 3/)).toBeTruthy();
    expect(screen.getByText("factory-ci")).toBeTruthy();
    // Grouped filters.
    fireEvent.click(screen.getByRole("button", { name: "Dropped" }));
    expect(screen.queryByText("Pipeline failed")).not.toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Observe" }));
    expect(await screen.findByText("Pipeline failed")).toBeTruthy();
    // Tracer MVP: no Health/Setup sections.
    expect(screen.queryByRole("button", { name: "Health" })).not.toBeTruthy();
    expect(screen.queryByRole("button", { name: "Setup" })).not.toBeTruthy();
    // One Intake rules section: list + inline editor, no popup/header duplicate.
    expect(screen.queryByRole("button", { name: "Edit intake" })).not.toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Intake rules" }));
    fireEvent.click(screen.getByRole("button", { name: "Edit intake" }));
    expect(await screen.findByLabelText("Intake YAML")).toBeTruthy();
    expect(screen.queryByRole("dialog")).not.toBeTruthy();
    expect(screen.getByRole("button", { name: "Save" })).toBeDisabled();
    fireEvent.click(screen.getByRole("button", { name: "Verify" }));
    await waitFor(() => expect(screen.getByText(/Verified vs last 1/)).toBeTruthy());
    expect(screen.getByRole("button", { name: "Save" })).not.toBeDisabled();
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByLabelText("Intake YAML")).not.toBeTruthy();
    expect(screen.getByRole("button", { name: "Edit intake" })).toBeTruthy();
  });

  it("empty state offers Add repo popup, GitLab only", async () => {
    vi.mocked(factoryApi.listGitLabLinks).mockResolvedValue({
      data: [],
      next_cursor: null,
    } as never);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <FactoryProjectChannels projectId="project-1" active canManage />
      </QueryClientProvider>,
    );
    fireEvent.click(await screen.findByRole("button", { name: "Add repo" }));
    expect(await screen.findByRole("dialog", { name: "Add repo" })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Connect a single repo →" }));
    expect(await screen.findByText("New channel")).toBeTruthy();
    expect(screen.getAllByText(/Slack/).length).toBeGreaterThan(0);
    expect(screen.queryByText(/Custom webhook mapper/)).not.toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /GitLab — merge requests/ }));
    expect(screen.getByLabelText("GitLab.com (default)")).toBeChecked();
    expect(screen.queryByLabelText("Wizard instance URL")).not.toBeTruthy();
    expect(screen.queryByLabelText("Wizard allow private instance")).not.toBeTruthy();
    fireEvent.click(screen.getByLabelText("Self-managed GitLab"));
    expect(screen.getByLabelText("Wizard instance URL")).toHaveValue("");
    expect(screen.getByText("Allow private/internal network address")).toBeTruthy();
    fireEvent.click(screen.getByLabelText("GitLab.com (default)"));
    expect(screen.queryByLabelText("Wizard instance URL")).not.toBeTruthy();
    fireEvent.change(screen.getByLabelText("Wizard GitLab project ID"), {
      target: { value: "43" },
    });
    fireEvent.change(screen.getByLabelText("Wizard repo path"), {
      target: { value: "group/other" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Link repo" }));
    expect(await screen.findByText(/Connect the bot/)).toBeTruthy();
    expect(screen.getByText(/Signing secret: we create the webhook/)).toBeTruthy();
    expect(factoryApi.linkGitLabProject).toHaveBeenCalledWith(
      "project-1",
      expect.objectContaining({ instance_url: "https://gitlab.com" }),
    );
    expect(screen.queryByRole("button", { name: "Connect with GitLab" })).not.toBeTruthy();
    expect(screen.getByLabelText("Wizard maintainer token")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Create bot + webhook" })).toBeTruthy();
    expect(screen.getByText(/maintainer token is not stored/)).toBeTruthy();
    // No per-project OAuth app or owner breadcrumb: admin subgroup/env
    // setup only, single repo uses the maintainer-token fallback above.
    expect(screen.queryByRole("button", { name: /For Omnigent service owner/ })).not.toBeTruthy();
    expect(screen.queryByText(/OMNIGENT_GITLAB_OAUTH_CLIENT_ID/)).not.toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Next" }));
    expect(await screen.findByRole("button", { name: "Send signed test delivery" })).toBeTruthy();
    expect(screen.getByText(/inert synthetic signed delivery/)).toBeTruthy();
  });

  it("repairs a healthy repo channel directly, then unlinks with confirm", async () => {
    vi.mocked(factoryApi.listGitLabLinks).mockResolvedValue({
      data: [link(), link({ id: "binding-2", gitlab_project_id: 43, project_path: "group/other" })],
      next_cursor: null,
    } as never);
    renderChannels();
    await openChannelActions();
    fireEvent.click(await screen.findByRole("menuitem", { name: "Repair" }));
    expect(await screen.findByRole("dialog", { name: /Repair group\/project/ })).toBeTruthy();
    expect(screen.getByText(/Maintainer token \(once, not stored\) — optional/)).toBeTruthy();
    expect(screen.getByText(/bot stays a Developer/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Repair bot + webhook" }));
    expect(await screen.findByText(/Repair complete/)).toBeTruthy();
    expect(screen.getByText(/Webhook created in GitLab/)).toBeTruthy();
    expect(factoryApi.repairGitLabChannel).toHaveBeenCalledWith(
      "project-1",
      "binding-1",
      undefined,
    );
    expect(screen.queryByRole("dialog", { name: /Repair/ })).not.toBeTruthy();

    await openChannelActions();
    fireEvent.click(await screen.findByRole("menuitem", { name: "Unlink" }));
    expect(await screen.findByRole("dialog", { name: /Unlink group\/project/ })).toBeTruthy();
    expect(screen.getByText(/webhook will be removed and this channel disabled/)).toBeTruthy();
    expect(screen.getByText(/stream and audit history are kept/)).toBeTruthy();
    // After unlink the refreshed list holds only the other (disabled) channel.
    vi.mocked(factoryApi.listGitLabLinks).mockResolvedValue({
      data: [
        link({
          id: "binding-2",
          gitlab_project_id: 43,
          project_path: "group/other",
          state: "disabled",
        }),
      ],
      next_cursor: null,
    } as never);
    fireEvent.click(screen.getByRole("button", { name: "Unlink channel" }));
    expect(await screen.findByText(/webhook removed and channel disabled/)).toBeTruthy();
    expect(factoryApi.unlinkGitLabProject).toHaveBeenCalledWith("project-1", "binding-1");
    const switcher = await screen.findByLabelText("Switch channel");
    await waitFor(() => expect(switcher.textContent).toContain("group/other"));
    expect(switcher.textContent).toContain("disabled");
  });

  it("requires a maintainer token when repair asks for one", async () => {
    vi.mocked(factoryApi.listGitLabLinks).mockResolvedValue({
      data: [link()],
      next_cursor: null,
    } as never);
    vi.mocked(factoryApi.repairGitLabChannel).mockResolvedValueOnce({
      binding_id: "binding-1",
      ok: false,
      checked_at: 1797000200,
      checks: [{ name: "bot_token", ok: false, detail: "Bot token invalid." }],
      steps: [
        {
          name: "bot_token",
          ok: false,
          action: "paste_maintainer_token",
          detail: "Paste a maintainer token to recreate the bot.",
        },
      ],
      bot_username: null,
      bot_expiry_days: null,
      webhook_url: "https://x/hook",
      last_delivery_at: null,
      recent_failures: 0,
    } as never);
    renderChannels();
    await openChannelActions();
    fireEvent.click(await screen.findByRole("menuitem", { name: "Repair" }));
    fireEvent.click(await screen.findByRole("button", { name: "Repair bot + webhook" }));
    expect(
      await screen.findByText(/Maintainer token \(once, not stored\) — required/),
    ).toBeTruthy();
    expect(screen.getByRole("button", { name: "Repair bot + webhook" })).toBeDisabled();
    fireEvent.change(screen.getByLabelText("Maintainer token (once, not stored)"), {
      target: { value: "maintainer-secret" },
    });
    expect(screen.getByRole("button", { name: "Repair bot + webhook" })).not.toBeDisabled();
    fireEvent.click(screen.getByRole("button", { name: "Repair bot + webhook" }));
    expect(await screen.findByText(/Repair complete/)).toBeTruthy();
    expect(factoryApi.repairGitLabChannel).toHaveBeenLastCalledWith(
      "project-1",
      "binding-1",
      "maintainer-secret",
    );
  });

  it("subgroup channel repair is admin-only and never calls repair", async () => {
    vi.mocked(factoryApi.listGitLabLinks).mockResolvedValue({
      data: [link({ ingress: "subgroup", subgroup_id: "subgroup-1" })],
      next_cursor: null,
    } as never);
    renderChannels();
    await openChannelActions();
    const repairItem = await screen.findByRole("menuitem", { name: "Repair" });
    expect(repairItem).toHaveAttribute("aria-disabled", "true");
    expect(screen.getByText("Subgroup repair is admin-only — ask an admin")).toBeTruthy();
    fireEvent.click(repairItem);
    expect(screen.queryByRole("dialog", { name: /Repair/ })).not.toBeTruthy();
    expect(factoryApi.repairGitLabChannel).not.toHaveBeenCalled();
  });

  it("enables Recheck access for OAuth-linked subgroup users and disables actions on disabled channels", async () => {
    vi.mocked(factoryApi.listProjectGitLabSubgroups).mockResolvedValue({
      object: "list",
      data: [
        {
          id: "subgroup-1",
          instance_url: "https://gitlab.example.com",
          group_path: "innersource",
          min_access_level: 40,
          min_access_label: "Maintainer",
          state: "connected",
          oauth_available: true,
          identity_linked: true,
          identity_username: "alice",
        },
      ],
      env: { configured: false, instance_url: null, default_instance_url: null },
      admin_breadcrumb: "Settings -> Admin -> Channels",
    } as never);
    vi.mocked(factoryApi.listGitLabLinks).mockResolvedValue({
      data: [link({ state: "disabled" })],
      next_cursor: null,
    } as never);
    renderChannels();
    await openChannelActions();
    expect(await screen.findByRole("menuitem", { name: "Repair" })).toHaveAttribute(
      "aria-disabled",
      "true",
    );
    expect(screen.getByRole("menuitem", { name: "Unlink" })).toHaveAttribute(
      "aria-disabled",
      "true",
    );
    fireEvent.keyDown(screen.getByRole("menu"), { key: "Escape" });
    fireEvent.click(screen.getByRole("button", { name: "Add repo" }));
    const recheckBtn = await screen.findByRole("button", { name: "Recheck access" });
    expect(recheckBtn).not.toBeDisabled();
  });

  it("keeps Slack events visible when a GitLab repo is also linked", async () => {
    vi.mocked(factoryApi.listGitLabLinks).mockResolvedValue({
      data: [link()],
      next_cursor: null,
    } as never);
    const gitlabEvent = {
      source: "gitlab",
      binding_id: "binding-1",
      external_id: "delivery-gl-1",
      entity_key: "gitlab:pipeline:9",
      type: "pipeline_failed",
      actor: "factory-bot",
      decision: "would_route" as const,
      reason: "mode_observe",
      rule: "factory-ci",
      config_version: 0,
      created_at: 1797000000,
      action: "lead_forward",
      event: {
        entity_kind: "pipeline",
        entity_number: 9,
        url: "https://gitlab.example.com/group/project/-/pipelines/123",
        title: "Fix the thing",
        status: "failed",
        failed_jobs: ["unit"],
        run_id: 123,
      },
    };
    const slackEvent = {
      source: "slack",
      binding_id: "slack-binding-1",
      external_id: "delivery-slack-1",
      entity_key: "slack:C0123:1797000100.0001",
      type: "slack_mention",
      actor: "U12345",
      decision: "would_route" as const,
      reason: "mode_observe",
      rule: "slack-mention",
      config_version: 0,
      created_at: 1797000100,
      action: "lead_forward",
      event: {
        entity_kind: "message",
        entity_number: null,
        url: "",
        title: "Need help with deploy",
        status: "",
        failed_jobs: [],
      },
    };
    vi.mocked(factoryApi.listChannelEvents).mockImplementation(async (_pid, _decision, bindingId) =>
      bindingId === "binding-1"
        ? {
            items: [gitlabEvent],
            next_offset: null,
            dropped_count: 1,
            observe_only: false,
          }
        : {
            items: [slackEvent, gitlabEvent],
            next_offset: null,
            dropped_count: 1,
            observe_only: false,
          },
    );

    renderChannels();
    expect(await screen.findByText("Pipeline failed")).toBeTruthy();
    expect(await screen.findByText("Mention")).toBeTruthy();
    expect(screen.getAllByText("Need help with deploy").length).toBeGreaterThan(0);
    expect(screen.getByText("slack-mention")).toBeTruthy();
    expect(factoryApi.listChannelEvents).toHaveBeenCalledWith("project-1", null, "binding-1");
    expect(factoryApi.listChannelEvents).toHaveBeenCalledWith("project-1", null, null);
  });
});
