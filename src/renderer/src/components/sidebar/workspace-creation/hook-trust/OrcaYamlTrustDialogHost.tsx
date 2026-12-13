import { ModalBoundary } from '@/app-shell/root-surfaces/app-root-surface-boundaries'
import { lazyWithRetry as lazy } from '@/app-shell/startup/lazy-with-retry'
import { useAppStore } from '@/store/index'
import { useEffect } from 'react'
import { appStoreActions } from '@/store/actions'
import { PipelineTrustDialog } from './PipelineTrustDialog'
import { isPipelineTrustRequest } from '@/runtime/pipelines/pipeline-trust-request'

const OrcaYamlTrustDialog = lazy(() => import('./OrcaYamlTrustDialog'))

/** Mounted at the app root so trust prompts work from Settings and toasts when the sidebar is unmounted. */
export function OrcaYamlTrustDialogHost(): React.JSX.Element | null {
  const open = useAppStore((s) => s.activeModal === 'confirm-orca-yaml-hooks')
  const data = useAppStore((s) => s.modalData)
  useEffect(
    () =>
      window.api.runtime.onPipelineTrustRequested?.((request) => {
        if (!useAppStore.getState().activeModal) {
          appStoreActions.openModal('confirm-orca-yaml-hooks', { pipelineTrust: request })
        }
      }),
    []
  )
  const request = data.pipelineTrust
  if (open && isPipelineTrustRequest(request)) {
    return (
      <PipelineTrustDialog
        request={request}
        target={
          typeof data.environmentId === 'string'
            ? { kind: 'environment', environmentId: data.environmentId }
            : { kind: 'local' }
        }
      />
    )
  }
  return open ? (
    <ModalBoundary boundaryId="modal.orca-yaml-trust" resetKey>
      <OrcaYamlTrustDialog />
    </ModalBoundary>
  ) : null
}
