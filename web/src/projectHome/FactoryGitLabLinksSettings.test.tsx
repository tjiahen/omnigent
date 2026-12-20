// A linked GitLab project shows its state; connecting reveals the one-time webhook secret.
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { CapabilitiesProvider } from "@/lib/CapabilitiesContext";
import { FALLBACK_SERVER_INFO } from "@/lib/capabilities";
import * as factoryApi from "@/lib/factoryApi";
import { FactoryGitLabLinksSettings } from "./FactoryGitLabLinksSettings";

vi.mock("@/hooks/useConversations", () => ({
  useProjects: () => ({ data: [{ id: "project-1" }] }),
}));

const LINK = {
  id: "link-1",
  instance_url: "https://gitlab.example.com",
  gitlab_project_id: 42,
  project_path: "group/project",
  state: "active" as const,
  linked_at: 1797000000,
  last_delivery_at: 1797000100,
  bot_username: "factory-bot",
  policy: {
    issue_opened: true,
    mr_lifecycle: true,
    mr_updates: false,
    pipeline_failed: true,
    notes: false,
  },
  cel_filter: null,
  service_account: {
    configured: false,
    bot_username: null,
    expires_at: null,
    token_state: null,
  },
  webhook_path: "/v1/projects/{project_id}/gitlab/webhooks/link-1",
  triggers: ["issue", "merge_request", "pipeline"],
};

vi.mock("@/lib/factoryApi", async (importOriginal) => ({
  ...(await importOriginal<typeof factoryApi>()),
  getFactoryOptInSettings: vi.fn(async () => ({ enabled: true, beta_available: true })),
  listGitLabLinks: vi.fn(async () => ({ data: [LINK], next_cursor: null })),
  linkGitLabProject: vi.fn(async () => ({ ...LINK, state: "starting", webhook_secret: "s3cret" })),
  setGitLabPolicy: vi.fn(async () => LINK),
  setGitLabServiceAccount: vi.fn(async () => LINK),
  listGitLabOAuthApps: vi.fn(async () => ({
    data: [
      {
        instance_url: "https://gitlab.example.com",
        client_id: "app-client-id",
        configured: true,
      },
    ],
    redirect_uri: "https://omnigent.example.com/v1/projects/project-1/gitlab/oauth/callback",
    env: {
      configured: false,
      instance_url: null,
      default_instance_url: "https://gitlab.example.com",
    },
    env_redirect_uri: "https://omnigent.example.com/v1/gitlab/oauth/callback",
  })),
  setGitLabOAuthApp: vi.fn(async () => ({
    instance_url: "https://gitlab.example.com",
    client_id: "app-client-id",
    configured: true,
    redirect_uri: "https://omnigent.example.com/v1/projects/project-1/gitlab/oauth/callback",
  })),
  removeGitLabOAuthApp: vi.fn(async () => ({ deleted: true })),
  startGitLabOAuth: vi.fn(async () => ({
    authorize_url: "https://gitlab.example.com/oauth/authorize?state=x",
    redirect_uri: "https://omnigent.example.com/v1/projects/project-1/gitlab/oauth/callback",
  })),
}));

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

function renderSettings(canManage = true) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={client}>
      <CapabilitiesProvider
        info={{ ...FALLBACK_SERVER_INFO, factory_available: true, features: { factory: true } }}
      >
        <MemoryRouter>
          <FactoryGitLabLinksSettings projectId="project-1" canManage={canManage} />
        </MemoryRouter>
      </CapabilitiesProvider>
    </QueryClientProvider>,
  );
}

describe("FactoryGitLabLinksSettings", () => {
  it("shows the linked project, its state and event toggles to the owner", async () => {
    renderSettings();
    expect(await screen.findByText("group/project")).toBeInTheDocument();
    expect(screen.getByText("Active")).toBeInTheDocument();
    expect(screen.getByLabelText("Issue opened for group/project")).toBeChecked();
    expect(screen.getByLabelText("Every merge request update for group/project")).not.toBeChecked();
    expect(screen.getByRole("button", { name: "Repair group/project" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Unlink group/project" })).toBeInTheDocument();
  });

  it("reveals the webhook URL and one-time secret after connecting", async () => {
    renderSettings();
    fireEvent.change(await screen.findByLabelText("Instance URL"), {
      target: { value: "https://gitlab.example.com" },
    });
    fireEvent.change(screen.getByLabelText("GitLab project ID"), { target: { value: "42" } });
    fireEvent.click(screen.getByRole("button", { name: "Connect GitLab project" }));
    expect(await screen.findByText("Finish setup in GitLab")).toBeInTheDocument();
    expect(screen.getByLabelText("Signing token (whsec_…)")).toHaveValue("s3cret");
    expect((screen.getByLabelText("Webhook URL") as HTMLInputElement).value).toContain(
      "/v1/projects/project-1/gitlab/webhooks/link-1",
    );
  });

  it("prefills the env default instance and lets the user override it", async () => {
    renderSettings();
    const instance = await screen.findByLabelText("Instance URL");
    await waitFor(() => expect(instance).toHaveValue("https://gitlab.example.com"));
    fireEvent.change(instance, { target: { value: "https://gitlab.com" } });
    fireEvent.change(screen.getByLabelText("GitLab project ID"), { target: { value: "42" } });
    fireEvent.click(screen.getByRole("button", { name: "Connect GitLab project" }));
    await waitFor(() =>
      expect(factoryApi.linkGitLabProject).toHaveBeenCalledWith(
        "project-1",
        expect.objectContaining({ instance_url: "https://gitlab.com" }),
      ),
    );
  });

  it("surfaces a CEL validation error from the server", async () => {
    vi.mocked(factoryApi.setGitLabPolicy).mockRejectedValueOnce(
      new Error("The CEL filter is not valid: CELParseError"),
    );
    renderSettings();
    fireEvent.change(await screen.findByLabelText("CEL filter for group/project"), {
      target: { value: "event.kind ==" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Save events for group/project" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("CEL filter is not valid");
  });

  it("shows the OAuth app panel, redirect URI and Connect button", async () => {
    renderSettings();
    expect(await screen.findByText("GitLab OAuth application")).toBeInTheDocument();
    await waitFor(() =>
      expect(screen.getByLabelText("Redirect URI")).toHaveValue(
        "https://omnigent.example.com/v1/projects/project-1/gitlab/oauth/callback",
      ),
    );
    expect(await screen.findByText(/client app-client-id · configured/)).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Connect group/project with GitLab OAuth" }),
    ).toBeInTheDocument();
    expect(screen.getByText("Connect with GitLab OAuth")).toBeInTheDocument();
    expect(screen.getByText(/Using this project's OAuth application/)).toBeInTheDocument();
    // Breadcrumb collapsed by default below the panel.
    const breadcrumb = screen.getByRole("button", {
      name: /For Omnigent service owner: enable one-click OAuth/,
    });
    expect(breadcrumb).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByText(/OMNIGENT_GITLAB_OAUTH_CLIENT_SECRET/)).not.toBeInTheDocument();
    // Paste fallback collapsed behind the toggle in project-app state.
    expect(
      screen.queryByLabelText("Service account token for group/project"),
    ).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Use a token instead" }));
    expect(screen.getByLabelText("Service account token for group/project")).toBeInTheDocument();
  });

  it("env app enables one-click Connect with no breadcrumb", async () => {
    vi.mocked(factoryApi.listGitLabOAuthApps).mockResolvedValue({
      data: [],
      redirect_uri: "https://omnigent.example.com/v1/projects/project-1/gitlab/oauth/callback",
      env: {
        configured: true,
        instance_url: "https://gitlab.example.com",
        default_instance_url: "https://gitlab.example.com",
      },
      env_redirect_uri: "https://omnigent.example.com/v1/gitlab/oauth/callback",
    });
    renderSettings();
    expect(
      (await screen.findAllByText(/One-click Connect is enabled by your service owner/)).length,
    ).toBeGreaterThan(0);
    expect(
      screen.queryByRole("button", { name: /For Omnigent service owner/ }),
    ).not.toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Connect group/project with GitLab OAuth" }),
    ).toBeInTheDocument();
  });

  it("shows readers sanitized status without controls", async () => {
    vi.mocked(factoryApi.listGitLabLinks).mockResolvedValueOnce({
      data: [
        {
          ...LINK,
          policy: undefined,
          webhook_path: undefined,
          triggers: undefined,
          service_account: undefined,
        },
      ],
      next_cursor: null,
    });
    renderSettings(false);
    expect(await screen.findByText("group/project")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Repair group/project" })).not.toBeInTheDocument();
    expect(screen.queryByLabelText("Instance URL")).not.toBeInTheDocument();
    expect(screen.queryByLabelText("CEL filter for group/project")).not.toBeInTheDocument();
  });

  it("saves a service account token without showing it back", async () => {
    renderSettings();
    fireEvent.click(await screen.findByRole("button", { name: "Use a token instead" }));
    const input = await screen.findByLabelText("Service account token for group/project");
    fireEvent.change(input, { target: { value: "glpat-secret" } });
    fireEvent.click(
      screen.getByRole("button", { name: "Save service account token for group/project" }),
    );
    await waitFor(() =>
      expect(factoryApi.setGitLabServiceAccount).toHaveBeenCalledWith("project-1", "link-1", {
        token: "glpat-secret",
      }),
    );
  });
});
