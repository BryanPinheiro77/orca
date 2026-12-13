import type { RuntimeClientEvent } from '../../../../shared/remote-runtime/session-graph/runtime-client-events'
import type { OrcaRuntimeService } from '../../orca-runtime'
import type { OrchestrationDb } from '../db/orchestration-db'
import { OrcaRuntimeWithClosedTabReopen } from '../../session-tabs/reopen/closed-tab-reopen-runtime'

export abstract class OrcaRuntimeWithPipelines extends OrcaRuntimeWithClosedTabReopen {
  protected abstract pipelineRuntimeService(): OrcaRuntimeService
  async listPipelines(repoSelector?: string) {
    const { readPipelineCatalog } = await import('../../../pipelines/read-pipelines')
    const repo = repoSelector ? await this.showRepo(repoSelector) : undefined
    return readPipelineCatalog(repo, this.requireStore().listSavedPipelines?.() ?? [])
  }

  override notifyMessageArrived(handle: string, messageType?: string, escalationId?: string): void {
    if (messageType === 'heartbeat') {
      return
    }
    const db = this._orchestrationDb
    if (
      db &&
      handle.startsWith('run:') &&
      db.db.prepare('SELECT 1 FROM pipeline_runs WHERE run_id = ?').get(handle.slice(4))
    ) {
      void import('./pipeline-driver')
        .then(({ pipelineDriver }) =>
          pipelineDriver(this.pipelineRuntimeService(), db).wake(handle.slice(4))
        )
        .catch((error) => console.warn('[pipelines] Mail wake failed', error))
      return
    }
    super.notifyMessageArrived(handle, messageType, escalationId)
  }

  requestPipelineTrust(
    event: Extract<RuntimeClientEvent, { type: 'pipelineTrustRequested' }>
  ): void {
    this.notifier?.pipelineTrustRequested?.(event)
    this.emitClientEvent(event)
  }
}

export function startPipelineRecovery(
  runtime: OrcaRuntimeService,
  db: OrchestrationDb,
  isCurrent: () => boolean
): void {
  const pipelineRuns = db.db
    .prepare("SELECT run_id FROM pipeline_runs WHERE status IN ('running', 'cancelling')")
    .all()
  if (pipelineRuns.length) {
    void import('./pipeline-driver')
      .then(({ pipelineDriver }) => {
        if (isCurrent()) {
          void pipelineDriver(runtime, db).restore(pipelineRuns.map((row) => String(row.run_id)))
        }
      })
      .catch((error) => console.warn('[pipelines] Restart recovery failed', error))
  }
}
