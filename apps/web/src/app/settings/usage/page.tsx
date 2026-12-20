'use client';

import { useSession } from 'next-auth/react';
import { useWorkspaceMode } from '@/lib/workspace-mode';
import { UsageQuotaConsole } from '@/components/settings/UsageQuotaConsole';

export default function UsageSettingsPage() {
  const { data: session } = useSession();
  const { activeWorkspace } = useWorkspaceMode();

  return (
    <main className="mx-auto max-w-7xl px-4 py-6 sm:px-6 lg:px-8">
      <UsageQuotaConsole
        key={activeWorkspace.id}
        workspaceId={activeWorkspace.id}
        accessToken={session?.accessToken}
      />
    </main>
  );
}
