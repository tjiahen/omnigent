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
  setGitLabServiceAccount: vi.fn(async () => LINK),
  listProjectGitLabSubgroups: vi.fn(async () => ({
    data: [],
    env: {
      configured: false,
      instance_url: null,
      default_instance_url: "https://gitlab.example.com",
    },
    is_admin: false,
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
  it("shows the linked project and its state to the owner", async () => {
    renderSettings();
    expect(await screen.findByText("group/project")).toBeInTheDocument();
    expect(screen.getByText("Active")).toBeInTheDocument();
    expect(screen.queryByLabelText("CEL filter for group/project")).not.toBeInTheDocument();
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

  it("single repo uses maintainer token fallback, no per-project OAuth", async () => {
    renderSettings();
    expect(await screen.findByRole("button", { name: "Create bot token for group/project" })).toBeInTheDocument();
    expect(screen.getByLabelText("Maintainer token for group/project")).toBeInTheDocument();
    expect(screen.queryByText("GitLab OAuth application")).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Connect group/project with GitLab OAuth" }),
    ).not.toBeInTheDocument();
  });

  it("shows readers sanitized status without controls", async () => {
    vi.mocked(factoryApi.listGitLabLinks).mockResolvedValueOnce({
      data: [
        {
          ...LINK,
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
