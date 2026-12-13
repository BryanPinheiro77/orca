import type { RpcContext } from '../../rpc/core'
import type { z } from 'zod'
import type { PipelineRun } from '../../../../shared/rpc-contract/pipelines/pipeline-params'
import type { PipelineDefinition } from '../../../../shared/pipelines/pipeline-schema'
import { pipelineApproval } from '../../../../shared/pipelines/pipeline-trust'
import { isFolderRepo } from '../../../../shared/repository/repo-kind'
import { isTuiAgent } from '../../../../shared/agent-launch/catalog/tui-agent-config'
import {
  preModeChatGetsFullAccess,
  newChatPermissionModeForSettings
} from '../../../../shared/agent-launch/permissions/agent-chat-permission-mode'
import type { OrcaRuntimeService } from '../../orca-runtime'
import { OrchestrationError } from '../orchestration-error'
import { createPipelineRun } from './pipeline-run-store'
import { pipelineDriver } from './pipeline-driver'

export async function prepareManualPipeline(
  runtime: OrcaRuntimeService,
  params: z.infer<typeof PipelineRun>
) {
  const workspace = await runtime.showManagedTerminalWorkspace(params.worktree)
  const repo = await runtime.showRepo(params.repo ?? `id:${workspace.repoId}`)
  if (workspace.repoId !== repo.id) {
    throw new OrchestrationError(
      'invalid_argument',
      'Pipeline worktree must belong to its repository'
    )
  }
  const catalog = await runtime.listPipelines(`id:${repo.id}`)
  const entry = catalog.pipelines.find((candidate) => candidate.id === params.id)
  if (!entry) {
    throw new OrchestrationError('invalid_argument', `Pipeline not found: ${params.id}`)
  }
  if (!entry.validation.valid) {
    throw new OrchestrationError(
      'invalid_argument',
      entry.validation.diagnostics
        .map((diagnostic) => `${diagnostic.path}: ${diagnostic.message}`)
        .join('\n')
    )
  }
  const { hash } = entry.validation
  const definition: PipelineDefinition = structuredClone(entry.validation.pipeline)
  if (definition.stages.some((stage) => stage.type !== 'agent' && stage.type !== 'command')) {
    throw new OrchestrationError(
      'invalid_argument',
      'Pipeline execution currently supports agent and command stages only; gates and actions are not available yet'
    )
  }
  if (
    definition.stages.some((stage) => stage.onFailure) ||
    definition.triggers?.some((trigger) => trigger !== 'manual')
  ) {
    throw new OrchestrationError(
      'invalid_argument',
      'Pipeline retries and automatic triggers are not available yet; use a manual definition without onFailure'
    )
  }
  if (
    definition.limits?.maxDurationMin !== undefined ||
    definition.limits?.maxSpendUsd !== undefined
  ) {
    throw new OrchestrationError(
      'invalid_argument',
      'Pipeline limits are not enforced yet; refusing to execute this definition'
    )
  }
  if (
    definition.stages.some(
      (stage) =>
        stage.needs.length > 1 ||
        definition.stages.filter((child) => child.needs.includes(stage.id)).length > 1
    ) ||
    definition.stages.filter((stage) => !stage.needs.length).length !== 1
  ) {
    throw new OrchestrationError(
      'invalid_argument',
      'Pipeline execution currently requires a single straight-line chain'
    )
  }
  if (params.startAt && !definition.stages.some((stage) => stage.id === params.startAt)) {
    throw new OrchestrationError('invalid_argument', `Unknown start stage: ${params.startAt}`)
  }
  if (
    isFolderRepo(repo) &&
    definition.stages.some((stage) => stage.type === 'agent' && stage.worktree !== 'current')
  ) {
    throw new OrchestrationError(
      'invalid_argument',
      'Folder workspaces support only worktree: current'
    )
  }
  for (const key of Object.keys(params.inputs ?? {})) {
    if (!Object.hasOwn(definition.inputs ?? {}, key)) {
      throw new OrchestrationError('invalid_argument', `Unknown pipeline input: ${key}`)
    }
  }
  for (const [key, input] of Object.entries(definition.inputs ?? {})) {
    const raw = params.inputs?.[key]
    const value = raw ?? input.default
    if (value === undefined && input.required) {
      throw new OrchestrationError('invalid_argument', `Missing pipeline input: ${key}`)
    }
    if (value !== undefined) {
      if (
        input.type === 'number' &&
        (String(value).trim() === '' || !Number.isFinite(Number(value)))
      ) {
        throw new OrchestrationError('invalid_argument', `Input ${key} must be a number`)
      }
      if (input.type === 'boolean' && !['true', 'false'].includes(String(value))) {
        throw new OrchestrationError('invalid_argument', `Input ${key} must be true or false`)
      }
    }
    if (value !== undefined) {
      if (input.type === 'number') {
        input.default = Number(value)
      } else if (input.type === 'boolean') {
        input.default = String(value) === 'true'
      } else {
        input.default = String(value)
      }
    }
  }
  const approval =
    entry.source === 'personal'
      ? { approved: true, fullAccess: false }
      : pipelineApproval(runtime.getUIState().trustedOrcaHooks, repo.id, definition.id, hash)
  const settings = runtime.requireStore().getSettings()
  for (const stage of definition.stages) {
    if (stage.type !== 'agent') {
      continue
    }
    if (stage.output) {
      throw new OrchestrationError(
        'invalid_argument',
        'Structured pipeline result schemas are not available yet'
      )
    }
    if (stage.review?.independence === 'different-agent') {
      const ancestors = [...stage.needs]
      while (ancestors.length) {
        const ancestorId = ancestors.pop()
        const previous = definition.stages.find((candidate) => candidate.id === ancestorId)!
        if (previous.type === 'agent' && previous.agent === stage.agent) {
          throw new OrchestrationError(
            'invalid_argument',
            `Stage ${stage.id} requires a different agent from ${previous.id}`
          )
        }
        ancestors.push(...previous.needs)
      }
    }
    if (stage.review?.independence === 'same-session') {
      throw new OrchestrationError(
        'invalid_argument',
        'Pipeline stages currently require fresh sessions'
      )
    }
    if (
      stage.permission === 'full-access' &&
      isTuiAgent(stage.agent) &&
      !approval.fullAccess &&
      !preModeChatGetsFullAccess(stage.agent, settings, process.platform)
    ) {
      stage.permission = newChatPermissionModeForSettings(stage.agent, settings) ?? 'ask'
    }
  }
  return { repo, workspace, entry, hash, definition, approved: approval.approved }
}

export async function runManualPipeline(
  runtime: OrcaRuntimeService,
  params: z.infer<typeof PipelineRun>,
  mutation?: RpcContext['orchestrationMutation']
) {
  const prepared = await prepareManualPipeline(runtime, params)
  if (params.dryRun) {
    return {
      dryRun: true as const,
      approved: prepared.approved,
      hash: prepared.hash,
      definition: prepared.definition,
      worktreeId: prepared.workspace.id
    }
  }
  if (!prepared.approved) {
    runtime.requestPipelineTrust({
      type: 'pipelineTrustRequested',
      repo: `id:${prepared.repo.id}`,
      pipelineId: params.id,
      hash: prepared.hash,
      definition: prepared.entry.validation.valid
        ? prepared.entry.validation.pipeline
        : prepared.definition
    })
    throw new OrchestrationError(
      'invalid_argument',
      `Pipeline ${params.id} is not trusted at hash ${prepared.hash}. Review and approve this version in Orca; the CLI cannot grant trust.`,
      {
        effectsApplied: false,
        pipelineTrust: { repoId: prepared.repo.id, pipelineId: params.id, hash: prepared.hash }
      }
    )
  }
  const db = runtime.getOrchestrationDb()
  const run = createPipelineRun(db, {
    definition: prepared.definition,
    hash: prepared.hash,
    source: prepared.entry.source === 'personal' ? 'user' : 'repo',
    repoId: prepared.repo.id,
    worktreeId: prepared.workspace.id,
    startAt: params.startAt,
    mutation
  })
  pipelineDriver(runtime, db).wake(run.run_id)
  return { runId: run.run_id, status: run.status }
}
