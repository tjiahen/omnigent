# Slack channel intake

Slack events enter the same Channels intake as GitLab: signed delivery,
dedupe by Slack `event_id`, deterministic gate, observe by default, live
rules pipe the envelope (with fixed `reply_destination` thread) to Lead.

## Setup

1. Admin: Settings → Admin → Channels → Slack workspaces. Paste the Slack
   app bot token, signing secret, and an Enterprise admin token with
   `admin.roles:read` (needed to verify Channel Manager roles).
2. In the Slack app, set the Events API request URL to
   `<Factory base URL>/v1/slack/events/<workspace_id>` (shown in Admin →
   Channels) and subscribe to `app_mention` and message events.
3. Invite the bot to the channel.
4. Factory user: Channels → Add Slack. Enter the channel ID and a one-time
   Slack user token (checked once, never stored). Connect succeeds only if
   Slack says you are the channel's Channel Manager or Channel Admin.
   Without the Enterprise admin token the check cannot answer and connect
   fails closed.

One channel, one ingress: a channel using the polling Slack manager cannot
also enable Events intake until the manager is unlinked.

## Rules

Built-in automation `slack-mention` (observe by default, immediate).
Custom rules use `on: slack/slack_mention`, `slack/slack_message`, or
`slack/slack_thread_reply`; CEL sees `slack.channel_id`, `slack.thread_ts`,
`slack.is_thread`. Bot messages are hard-dropped. Replies must go to the
envelope's `reply_destination` thread only.

Secrets live in the encrypted connections table (`provider=factory_slack`);
the workspace doc (kind 138) holds refs only. Disconnecting the workspace
purges secrets and queued work is dropped as revoked. Kill switch:
`OMNIGENT_FEATURES=factory,-factory_channel_intake`.
