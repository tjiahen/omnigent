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
    render(<GitLabSubgroupsSettings />);
    expect(await screen.findByText(/No GitLab OAuth app is needed/)).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Subgroup path"), {
      target: { value: "innersource" },
    });
    fireEvent.change(screen.getByLabelText("Subgroup ID"), { target: { value: "7" } });
    fireEvent.change(screen.getByLabelText("Minimum access to select a repo"), {
      target: { value: "30" },
    });
    fireEvent.change(screen.getByLabelText("Subgroup service-account token"), {
      target: { value: "group-secret" },
    });
    fireEvent.change(screen.getByLabelText("Subgroup webhook signing secret"), {
      target: { value: "whsec_test-secret" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Connect subgroup" }));
    expect(await screen.findByText(/Connected innersource/)).toBeTruthy();
    expect(factoryApi.connectGitLabSubgroup).toHaveBeenCalledWith(
      expect.objectContaining({
        group_id: 7,
        group_path: "innersource",
        min_access_level: 30,
        webhook_secret: "whsec_test-secret",
      }),
    );
  });

  it("non-admin sees breadcrumb, no connect controls", async () => {
    vi.mocked(identity.getCurrentIsAdmin).mockReturnValue(false);
    render(<GitLabSubgroupsSettings />);
    expect(await screen.findByText(/Only an Omnigent admin/)).toBeTruthy();
    expect(screen.queryByLabelText("Subgroup service-account token")).not.toBeTruthy();
  });
});
