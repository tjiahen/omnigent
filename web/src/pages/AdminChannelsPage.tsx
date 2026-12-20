// Admin → Channels: connect GitLab subgroups once for every factory.
import { PageScroll } from "@/components/PageScroll";
import { SettingsGroup } from "@/components/SettingsGroup";
import { GitLabSubgroupsSettings } from "@/pages/settings/GitLabSubgroupsSettings";

export function AdminChannelsPage() {
  return (
    <PageScroll maxWidthClassName="max-w-4xl" contentClassName="px-4 md:px-8" extraBottom="2.5rem">
      <h1 className="text-2xl font-medium">Channels</h1>
      <p className="mt-1 mb-6 text-sm text-muted-foreground">
        Connect channel sources once. Factory users then pick repos in their project.
      </p>
      <SettingsGroup title="GitLab subgroups" testId="settings-group-admin-channels-gitlab">
        <GitLabSubgroupsSettings />
      </SettingsGroup>
    </PageScroll>
  );
}
