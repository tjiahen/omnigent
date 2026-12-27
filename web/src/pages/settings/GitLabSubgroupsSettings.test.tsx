import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import * as factoryApi from "@/lib/factoryApi";
import * as identity from "@/lib/identity";
import { GitLabSubgroupsSettings } from "./GitLabSubgroupsSettings";

vi.mock("@/lib/identity", async (importOriginal) => ({
  ...(await importOriginal<typeof identity>()),
  getCurrentIsAdmin: vi.fn(() => true),
}));
vi.mock("@/lib/factoryApi", async (importOriginal) => ({
  ...(await importOriginal<typeof factoryApi>()),
  listGitLabSubgroupsAdmin: vi.fn(async () => ({
    data: [],
    env: { default_instance_url: "https://gitlab.example.com" },
  })),
  updateGitLabSubgroup: vi.fn(async () => ({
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
  })),
  startGitLabSubgroupOAuth: vi.fn(async () => ({
    authorize_url: "https://gitlab.example.com/oauth/authorize?state=x",
    app_source: "group",
    scope: "api",
  })),
  connectGitLabSubgroup: vi.fn(async () => ({
    id: "subgroup-1",
    instance_url: "https://gitlab.example.com",
    group_id: 7,
    group_path: "innersource",
    state: "connected",
    bot_username: "factory-bot",
    bot_scope: "subgroup",
    min_access_level: 40,
    min_access_label: "Maintainer",
    expires_at: null,
    last_delivery_at: null,
    webhook_configured: true,
  })),
}));

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("GitLabSubgroupsSettings", () => {
  it("admin connects subgroup by pasting service token and webhook secret", async () => {
    vi.mocked(factoryApi.listGitLabSubgroupsAdmin).mockResolvedValueOnce({
      data: [],
      env: {
        default_instance_url: null,
        factory_base_url: "https://factory.example.com",
        factory_redirect_uri: "https://factory.example.com/v1/gitlab/oauth/callback",
        factory_base_url_error: null,
      },
    } as never);
    render(<GitLabSubgroupsSettings />);
    expect(await screen.findByText(/1 Setup GitLab app/)).toBeTruthy();
    expect(screen.getByText("https://factory.example.com/v1/gitlab/oauth/callback")).toBeTruthy();
    expect(screen.getByText(/2 Connected/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Setup GitLab app" })).toBeTruthy();
    expect(screen.getByText(/\/v1\/gitlab\/oauth\/callback/)).toBeTruthy();
    expect(screen.queryByLabelText("Subgroup service-account token")).not.toBeTruthy();
    expect(screen.getByLabelText("Group OAuth client ID")).toBeTruthy();
    // GitLab.com default: no URL or private-network checkbox.
    expect(screen.getByLabelText("GitLab.com (default)")).toBeChecked();
    expect(screen.queryByLabelText("Subgroup instance URL")).not.toBeTruthy();
    expect(screen.queryByLabelText("Allow private GitLab instance")).not.toBeTruthy();
    fireEvent.click(screen.getByLabelText("Self-managed GitLab"));
    expect(screen.getByLabelText("Subgroup instance URL")).toHaveValue("");
    expect(screen.getByText("Allow private/internal network address")).toBeTruthy();
    fireEvent.click(screen.getByLabelText("GitLab.com (default)"));
    expect(screen.queryByLabelText("Subgroup instance URL")).not.toBeTruthy();
    fireEvent.change(screen.getByLabelText("Subgroup path"), {
      target: { value: "innersource" },
    });
    expect(screen.queryByLabelText("Subgroup ID")).not.toBeTruthy();
    fireEvent.change(screen.getByLabelText("Minimum access to select a repo"), {
      target: { value: "30" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Paste token instead" }));
    expect(screen.getByText(/Signing secret: leave blank — we create the webhook/)).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Subgroup service-account token"), {
      target: { value: "group-secret" },
    });
    fireEvent.change(screen.getByLabelText("Subgroup webhook signing secret"), {
      target: { value: "whsec_test-secret" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Connect subgroup" }));
    expect(await screen.findByText(/Connected · innersource/)).toBeTruthy();
    expect(factoryApi.connectGitLabSubgroup).toHaveBeenCalledWith(
      expect.objectContaining({
        group_path: "innersource",
        min_access_level: 30,
        instance_url: "https://gitlab.com",
        webhook_secret: "whsec_test-secret",
      }),
    );
  });

  it("admin edits connection and label explains subgroup path", async () => {
    vi.mocked(factoryApi.listGitLabSubgroupsAdmin).mockResolvedValue({
      data: [
        {
          id: "subgroup-1",
          instance_url: "https://gitlab.example.com",
          group_path: "innersource",
          state: "connected",
          bot_username: "factory-bot",
          bot_scope: "subgroup",
          min_access_level: 40,
          min_access_label: "Maintainer",
          expires_at: null,
          last_delivery_at: null,
          webhook_configured: true,
          allow_private_instance: true,
        },
      ],
      env: { default_instance_url: null },
    } as never);
    render(<GitLabSubgroupsSettings />);
    expect(await screen.findByText("innersource")).toBeTruthy();
    expect(screen.getByText(/● Connected/)).toBeTruthy();
    expect(screen.getByText(/Maintainer\+ · bot factory-bot/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Connect subgroup with GitLab" })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Edit connection" }));
    expect(screen.getByLabelText("Edit subgroup instance URL")).toHaveValue(
      "https://gitlab.example.com",
    );
    expect(screen.getByLabelText("Edit allow private GitLab instance")).toBeChecked();
    fireEvent.change(screen.getByLabelText("Rotate subgroup service-account token"), {
      target: { value: "rotated-token" },
    });
    fireEvent.change(screen.getByLabelText("Edit minimum access"), { target: { value: "30" } });
    fireEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(await screen.findByText(/Webhook revalidated/)).toBeTruthy();
    expect(factoryApi.updateGitLabSubgroup).toHaveBeenCalledWith(
      "subgroup-1",
      expect.objectContaining({
        instance_url: "https://gitlab.example.com",
        group_path: "innersource",
        min_access_level: 30,
        token: "rotated-token",
        allow_private_instance: true,
      }),
    );
  });

  it("env app for another instance still shows group app fields", async () => {
    vi.mocked(factoryApi.listGitLabSubgroupsAdmin).mockResolvedValueOnce({
      data: [],
      env: {
        configured: true,
        instance_url: "https://gitlab.example.com",
        default_instance_url: "https://gitlab.example.com",
      },
    } as never);
    render(<GitLabSubgroupsSettings />);
    // Prefilled self-managed instance matches env app: no client fields.
    expect(await screen.findByText(/deployment GitLab app/)).toBeTruthy();
    expect(screen.queryByLabelText("Group OAuth client ID")).not.toBeTruthy();
    // Switching to GitLab.com: env app no longer applies, fields return.
    fireEvent.click(screen.getByLabelText("GitLab.com (default)"));
    expect(await screen.findByLabelText("Group OAuth client ID")).toBeTruthy();
    expect(screen.getByText(/not this instance/)).toBeTruthy();
  });

  it("duplicate subgroup reconnects and disconnected card offers Reconnect", async () => {
    vi.mocked(factoryApi.listGitLabSubgroupsAdmin).mockResolvedValue({
      data: [
        {
          id: "subgroup-1",
          instance_url: "https://gitlab.com",
          group_path: "innersource",
          state: "disconnected",
          bot_username: "factory-bot",
          bot_scope: "subgroup",
          min_access_level: 40,
          min_access_label: "Maintainer",
          expires_at: null,
          last_delivery_at: null,
          webhook_configured: true,
        },
      ],
      env: { default_instance_url: null },
    } as never);
    render(<GitLabSubgroupsSettings />);
    fireEvent.click(await screen.findByRole("button", { name: "Reconnect" }));
    expect(await screen.findByText(/already disconnected/)).toBeTruthy();
    expect(screen.getByLabelText("Subgroup path")).toHaveValue("innersource");
    expect(screen.getByRole("button", { name: "Reconnect subgroup" })).toBeTruthy();
  });

  it("oauth error return reopens setup with the reason", async () => {
    window.history.replaceState(
      null,
      "",
      "/settings/admin-channels?gitlab_oauth=error&gitlab_oauth_message=GitLab+authorization+was+denied.",
    );
    vi.mocked(factoryApi.listGitLabSubgroupsAdmin).mockResolvedValueOnce({
      data: [
        {
          id: "subgroup-1",
          instance_url: "https://gitlab.com",
          group_path: "other",
          state: "connected",
          bot_scope: "subgroup",
          min_access_level: 40,
          min_access_label: "Maintainer",
          expires_at: null,
          last_delivery_at: null,
          webhook_configured: true,
        },
      ],
      env: { default_instance_url: null },
    } as never);
    render(<GitLabSubgroupsSettings />);
    expect(await screen.findByText(/authorization was denied/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Setup GitLab app" })).toBeTruthy();
    expect(window.location.search).toBe("");
  });

  it("missing Factory base URL stops setup with a clear error", async () => {
    vi.mocked(factoryApi.listGitLabSubgroupsAdmin).mockResolvedValueOnce({
      data: [],
      env: {
        default_instance_url: null,
        factory_base_url: null,
        factory_redirect_uri: null,
        factory_base_url_error:
          "Factory base URL is not configured. Set OMNIGENT_FACTORY_BASE_URL, restart, then retry setup.",
      },
    } as never);
    render(<GitLabSubgroupsSettings />);
    expect(await screen.findByRole("alert")).toHaveTextContent(/OMNIGENT_FACTORY_BASE_URL/);
    expect(screen.getByRole("button", { name: "Setup GitLab app" })).toBeDisabled();
  });

  it("non-admin sees breadcrumb, no connect controls", async () => {
    vi.mocked(identity.getCurrentIsAdmin).mockReturnValue(false);
    render(<GitLabSubgroupsSettings />);
    expect(await screen.findByText(/Ask an admin to connect/)).toBeTruthy();
    expect(screen.queryByLabelText("Subgroup service-account token")).not.toBeTruthy();
  });
});
