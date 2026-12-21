// Admin → Channels: connect GitLab subgroups and Slack workspaces once.
import { PageScroll } from "@/components/PageScroll";
import { SettingsGroup } from "@/components/SettingsGroup";
import { GitLabSubgroupsSettings } from "@/pages/settings/GitLabSubgroupsSettings";
import { SlackWorkspacesSettings } from "@/pages/settings/SlackWorkspacesSettings";

export function AdminChannelsPage() {
  return (
    <PageScroll maxWidthClassName="max-w-4xl" contentClassName="px-4 md:px-8" extraBottom="2.5rem">
      <h1 className="text-2xl font-medium">Channels</h1>
      <p className="mt-1 mb-6 text-sm text-muted-foreground">
        Connect GitLab or Slack once. Factory users pick repos or channels.
      </p>
      <SettingsGroup title="GitLab subgroups" testId="settings-group-admin-channels-gitlab">
        <GitLabSubgroupsSettings />
      </SettingsGroup>
      <SettingsGroup title="Slack workspaces" testId="settings-group-admin-channels-slack">
        <SlackWorkspacesSettings />
      </SettingsGroup>
    </PageScroll>
  );
}
