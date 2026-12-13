import { defineMethod, InvalidArgumentError } from '../../core'
import { summarizePipelineCatalog } from '../../../../../shared/pipelines/pipeline-catalog'
import {
  remoteRpcContentBudget,
  remoteRpcResultExceedsContentBudget
} from '../../../../../shared/remote-runtime/rpc/remote-rpc-content-budget'
import {
  PipelineList,
  PipelineShow,
  PipelineValidate,
  PipelineRun,
  PipelineRunId,
  PipelineApprove
} from '../../../../../shared/rpc-contract/pipelines/pipeline-params'
import { runManualPipeline } from '../../../orchestration/pipelines/manual-pipeline'
import {
  getPipelineRun,
  listPipelineRuns,
  pipelineStages
} from '../../../orchestration/pipelines/pipeline-run-store'
import { pipelineDriver } from '../../../orchestration/pipelines/pipeline-driver'
import { withPipelineApproved } from '../../../../../shared/pipelines/pipeline-trust'

export const PIPELINE_METHODS = [
  defineMethod({
    name: 'pipelines.run',
    permission: 'workspace',
    share: 'not-shared',
    params: PipelineRun,
    handler: (params, context) =>
      runManualPipeline(context.runtime, params, context.orchestrationMutation)
  }),
  defineMethod({
    name: 'pipelines.runs',
    permission: 'workspace',
    share: 'not-shared',
    params: PipelineList,
    handler: async ({ repo }, { runtime }) => ({
      runs: listPipelineRuns(
        runtime.getOrchestrationDb(),
        repo ? (await runtime.showRepo(repo)).id : undefined
      )
    })
  }),
  defineMethod({
    name: 'pipelines.status',
    permission: 'workspace',
    share: 'not-shared',
    params: PipelineRunId,
    handler: ({ run }, { runtime, requestId }) => {
      const db = runtime.getOrchestrationDb()
      const result = { run: getPipelineRun(db, run), stages: pipelineStages(db, run) }
      if (remoteRpcResultExceedsContentBudget(result, remoteRpcContentBudget(requestId ?? ''))) {
        throw new InvalidArgumentError(
          'Pipeline status exceeds the RPC reply budget; inspect its Tasks and inbox separately.'
        )
      }
      return result
    }
  }),
  defineMethod({
    name: 'pipelines.cancel',
    permission: 'workspace',
    share: 'not-shared',
    params: PipelineRunId,
    handler: async ({ run }, { runtime }) => {
      await pipelineDriver(runtime).cancel(run)
      return { run: getPipelineRun(runtime.getOrchestrationDb(), run) }
    }
  }),
  defineMethod({
    name: 'pipelines.approve',
    permission: 'workspace',
    share: 'not-shared',
    params: PipelineApprove,
    handler: async ({ repo, id, hash, fullAccess }, { runtime, caller }) => {
      if (caller?.kind !== 'desktop' && !(caller?.kind === 'paired-device' && !caller.agent)) {
        throw new InvalidArgumentError(
          'Pipeline trust requires an interactive Orca client; the CLI cannot grant trust'
        )
      }
      const selected = await runtime.showRepo(repo)
      const entry = (await runtime.listPipelines(repo)).pipelines.find(
        (pipeline) => pipeline.id === id
      )
      if (
        entry?.source !== 'repository' ||
        !entry.validation.valid ||
        entry.validation.hash !== hash
      ) {
        throw new InvalidArgumentError(
          'Pipeline changed while it was being reviewed; review the current definition again'
        )
      }
      runtime.updateUIState({
        trustedOrcaHooks: withPipelineApproved(
          runtime.getUIState().trustedOrcaHooks ?? {},
          selected.id,
          id,
          hash,
          fullAccess
        )
      })
      return { approved: true, hash }
    }
  }),
  defineMethod({
    name: 'pipelines.list',
    permission: 'workspace',
    share: 'not-shared',
    params: PipelineList,
    handler: async ({ repo }, { runtime, requestId }) => {
      const catalog = summarizePipelineCatalog(await runtime.listPipelines(repo))
      if (remoteRpcResultExceedsContentBudget(catalog, remoteRpcContentBudget(requestId ?? ''))) {
        throw new InvalidArgumentError(
          'Pipeline catalog exceeds the RPC reply budget; reduce the number or size of definitions.'
        )
      }
      return catalog
    }
  }),
  defineMethod({
    name: 'pipelines.show',
    permission: 'workspace',
    share: 'not-shared',
    params: PipelineShow,
    handler: async ({ repo, id }, { runtime }) => {
      const catalog = await runtime.listPipelines(repo)
      const pipeline = catalog.pipelines.find((entry) => entry.id === id)
      if (!pipeline) {
        throw new InvalidArgumentError(`Pipeline not found: ${id}`)
      }
      return { pipeline, warnings: catalog.warnings }
    }
  }),
  defineMethod({
    name: 'pipelines.validate',
    permission: 'workspace',
    share: 'not-shared',
    params: PipelineValidate,
    handler: async ({ content }) => {
      const { validatePipeline } = await import('../../../../../shared/pipelines/validate-pipeline')
      return validatePipeline(content)
    }
  })
]
