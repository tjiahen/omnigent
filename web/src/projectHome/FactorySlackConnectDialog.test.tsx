import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import * as factoryApi from "@/lib/factoryApi";
import { ApiError } from "@/lib/sessionsApi";
import { FactorySlackConnectDialog } from "./FactorySlackConnectDialog";

vi.mock("@/lib/factoryApi", async (importOriginal) => ({
  ...(await importOriginal<typeof factoryApi>()),
  listProjectSlackWorkspaces: vi.fn(async () => ({ data: [] })),
  connectSlackChannel: vi.fn(async () => ({
    id: "slack-binding-1",
    channel_name: "ops-alerts",
    events_path: "/v1/slack/events/ws-1",
  })),
}));

const workspace: factoryApi.SlackWorkspace = {
  id: "ws-1",
  team_id: "T0123",
  team_name: "Acme Corp",
  bot_user_id: "U_BOT",
  state: "connected",
  signing_secret_configured: true,
  bot_token_configured: true,
  admin_token_configured: true,
  events_path: "/v1/slack/events/ws-1",
};

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("FactorySlackConnectDialog", () => {
  it("shows empty workspace prompt when no Slack workspace is connected", async () => {
    vi.mocked(factoryApi.listProjectSlackWorkspaces).mockResolvedValueOnce({ data: [] });

    render(
      <FactorySlackConnectDialog
        projectId="project-1"
        open
        onOpenChange={vi.fn()}
        onConnected={vi.fn()}
      />,
    );

    expect(await screen.findByText(/No Slack workspace connected/)).toBeTruthy();
    expect(screen.getByRole("button", { name: "Check Channel Manager + connect" })).toBeDisabled();
  });

  it("connects a Slack channel and masks the user token input", async () => {
    vi.mocked(factoryApi.listProjectSlackWorkspaces).mockResolvedValueOnce({ data: [workspace] });
    const onOpenChange = vi.fn();
    const onConnected = vi.fn();

    render(
      <FactorySlackConnectDialog
        projectId="project-1"
        open
        onOpenChange={onOpenChange}
        onConnected={onConnected}
      />,
    );

    const workspaceSelect = await screen.findByLabelText("Slack workspace");
    expect(workspaceSelect).toHaveValue("ws-1");

    const channelInput = screen.getByLabelText("Slack channel ID");
    const tokenInput = screen.getByLabelText("Slack user token");
    expect(tokenInput).toHaveAttribute("type", "password");

    const submitBtn = screen.getByRole("button", { name: "Check Channel Manager + connect" });
    expect(submitBtn).toBeDisabled();

    fireEvent.change(channelInput, { target: { value: " C0123ABCD " } });
    fireEvent.change(tokenInput, { target: { value: " xoxp-user-token " } });
    expect(submitBtn).not.toBeDisabled();

    fireEvent.click(submitBtn);

    await waitFor(() =>
      expect(factoryApi.connectSlackChannel).toHaveBeenCalledWith("project-1", {
        workspace_id: "ws-1",
        channel_id: "C0123ABCD",
        user_token: "xoxp-user-token",
      }),
    );
    expect(onOpenChange).toHaveBeenCalledWith(false);
    expect(onConnected).toHaveBeenCalledWith(
      "Slack channel #ops-alerts connected in observe mode. Events URL path: /v1/slack/events/ws-1",
    );
  });

  it("displays a 403 error message when Channel Manager check fails", async () => {
    vi.mocked(factoryApi.listProjectSlackWorkspaces).mockResolvedValueOnce({ data: [workspace] });
    vi.mocked(factoryApi.connectSlackChannel).mockRejectedValueOnce(
      new ApiError("Only a Channel Manager can connect this channel", 403, null),
    );
    const onOpenChange = vi.fn();
    const onConnected = vi.fn();

    render(
      <FactorySlackConnectDialog
        projectId="project-1"
        open
        onOpenChange={onOpenChange}
        onConnected={onConnected}
      />,
    );

    await screen.findByLabelText("Slack workspace");
    fireEvent.change(screen.getByLabelText("Slack channel ID"), {
      target: { value: "C0123ABCD" },
    });
    fireEvent.change(screen.getByLabelText("Slack user token"), {
      target: { value: "xoxp-not-manager" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Check Channel Manager + connect" }));

    const alert = await screen.findByRole("alert");
    expect(alert.textContent).toBe(
      "You can't do this: Only a Channel Manager can connect this channel",
    );
    expect(onOpenChange).not.toHaveBeenCalledWith(false);
    expect(onConnected).not.toHaveBeenCalled();
  });
});
