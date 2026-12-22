import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import * as factoryApi from "@/lib/factoryApi";
import { SlackWorkspacesSettings } from "./SlackWorkspacesSettings";

vi.mock("@/lib/factoryApi", async (importOriginal) => ({
  ...(await importOriginal<typeof factoryApi>()),
  listSlackWorkspacesAdmin: vi.fn(async () => ({ data: [] })),
  connectSlackWorkspace: vi.fn(async () => ({
    id: "ws-1",
    team_id: "T0123",
    team_name: "Acme Corp",
    bot_user_id: "U_BOT",
    state: "connected",
    signing_secret_configured: true,
    bot_token_configured: true,
    admin_token_configured: true,
    events_path: "/v1/slack/events/ws-1",
  })),
  disconnectSlackWorkspace: vi.fn(async () => ({
    id: "ws-1",
    team_id: "T0123",
    team_name: "Acme Corp",
    bot_user_id: "U_BOT",
    state: "disconnected",
    signing_secret_configured: false,
    bot_token_configured: false,
    admin_token_configured: false,
    events_path: "/v1/slack/events/ws-1",
  })),
}));

const connectedWorkspace: factoryApi.SlackWorkspace = {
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

describe("SlackWorkspacesSettings", () => {
  it("connects a Slack workspace and masks secret inputs", async () => {
    vi.mocked(factoryApi.listSlackWorkspacesAdmin)
      .mockResolvedValueOnce({ data: [] })
      .mockResolvedValueOnce({ data: [connectedWorkspace] });

    render(<SlackWorkspacesSettings />);

    const botInput = screen.getByLabelText("Slack bot token");
    const secretInput = screen.getByLabelText("Slack signing secret");
    const adminInput = screen.getByLabelText("Slack admin token");
    expect(botInput).toHaveAttribute("type", "password");
    expect(secretInput).toHaveAttribute("type", "password");
    expect(adminInput).toHaveAttribute("type", "password");

    const connectBtn = screen.getByRole("button", { name: "Connect Slack workspace" });
    expect(connectBtn).toBeDisabled();

    fireEvent.change(botInput, { target: { value: "  xoxb-bot-token  " } });
    fireEvent.change(secretInput, { target: { value: "  signing-secret-123  " } });
    fireEvent.change(adminInput, { target: { value: "  xoxp-admin-token  " } });
    expect(connectBtn).not.toBeDisabled();

    fireEvent.click(connectBtn);

    expect(await screen.findByText(/Acme Corp · connected/)).toBeTruthy();
    expect(screen.getByText("/v1/slack/events/ws-1")).toBeTruthy();
    expect(screen.getByText(/admin token set/)).toBeTruthy();
    expect(factoryApi.connectSlackWorkspace).toHaveBeenCalledWith({
      bot_token: "xoxb-bot-token",
      signing_secret: "signing-secret-123",
      admin_token: "xoxp-admin-token",
    });
    expect(botInput).toHaveValue("");
    expect(secretInput).toHaveValue("");
    expect(adminInput).toHaveValue("");
  });

  it("disconnects a connected workspace and refreshes the list", async () => {
    vi.mocked(factoryApi.listSlackWorkspacesAdmin)
      .mockResolvedValueOnce({ data: [connectedWorkspace] })
      .mockResolvedValueOnce({
        data: [{ ...connectedWorkspace, state: "disconnected", admin_token_configured: false }],
      });

    render(<SlackWorkspacesSettings />);

    expect(await screen.findByText(/Acme Corp · connected/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Disconnect" }));

    expect(await screen.findByText(/Acme Corp · disconnected/)).toBeTruthy();
    expect(factoryApi.disconnectSlackWorkspace).toHaveBeenCalledWith("ws-1");
    expect(screen.queryByRole("button", { name: "Disconnect" })).not.toBeTruthy();
  });

  it("shows an alert banner when disconnect fails", async () => {
    vi.mocked(factoryApi.listSlackWorkspacesAdmin).mockResolvedValue({
      data: [connectedWorkspace],
    });
    vi.mocked(factoryApi.disconnectSlackWorkspace).mockRejectedValueOnce(
      new Error("Storage unavailable"),
    );

    render(<SlackWorkspacesSettings />);

    expect(await screen.findByText(/Acme Corp · connected/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Disconnect" }));

    const alert = await screen.findByRole("alert");
    expect(alert.textContent).toContain("Storage unavailable");
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "Disconnect" })).not.toBeDisabled(),
    );
  });
});
