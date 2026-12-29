import * as z from 'zod'
import { lazyZodSchema } from '../schema/lazy-zod-schema'
import type { AgentSessionContextUsage } from '../agent-session/conversation-context/agent-session-context-usage'
import { contextTokensFromUsage } from '../agent-session/conversation-context/agent-session-context-usage'
import { latestAutomationOccurrenceAtOrBefore } from '../automations/scheduling/automation-schedule-occurrences'

const homeRotationFields = () =>
  z
    .object({
      on: z.boolean(),
      dailyAt: z
        .string()
        .regex(/^([01]\d|2[0-3]):[0-5]\d$/)
        .nullable(),
      afterTurns: z.number().int().min(1).max(100_000).nullable(),
      contextTokens: z.number().int().min(1024).max(10_000_000).nullable(),
      contextPercent: z.number().int().min(1).max(100).nullish(),
      saveOpenItems: z.boolean(),
      summarizeContext: z.boolean()
    })
    .strict()

export const BotHomeRotationPatch = lazyZodSchema(() => homeRotationFields().partial())
export const BotHomeRotationSetting = lazyZodSchema(() =>
  homeRotationFields()
    .extend({ summarizeContext: z.boolean().default(false) })
    .refine(
      (setting) =>
        !setting.on ||
        setting.dailyAt !== null ||
        setting.afterTurns !== null ||
        setting.contextTokens !== null ||
        setting.contextPercent != null,
      'Enable at least one Home rotation trigger.'
    )
    .transform((setting) => {
      // Older hosts reject the entire policy if an unknown field survives a clear.
      if (setting.contextPercent === null) {
        delete setting.contextPercent
      }
      return setting
    })
)

export type BotHomeRotation = z.infer<typeof BotHomeRotationSetting>
export const HOME_ROTATION_OFF: BotHomeRotation = {
  on: false,
  dailyAt: null,
  afterTurns: null,
  contextTokens: null,
  saveOpenItems: false,
  summarizeContext: false
}

export function patchedHomeRotationSetting(
  current: BotHomeRotation | undefined,
  patch: Partial<BotHomeRotation>
): BotHomeRotation {
  return BotHomeRotationSetting.parse({ ...(current ?? HOME_ROTATION_OFF), ...patch })
}

export const BotHomeRotationSchema = lazyZodSchema(() =>
  z.object({ setting: BotHomeRotationSetting, since: z.number().finite().nonnegative() })
)

export function homeRotationReason(
  policy: z.infer<typeof BotHomeRotationSchema>,
  homeCreatedAt: number,
  endedTurns: number,
  context: AgentSessionContextUsage | null,
  now: number
): 'daily' | 'turns' | 'context' | null {
  const setting = policy.setting
  if (!setting.on || now < policy.since || now < homeCreatedAt) {
    return null
  }
  if (setting.dailyAt) {
    const [hour, minute] = setting.dailyAt.split(':').map(Number)
    const after = Math.max(homeCreatedAt, policy.since)
    const slot = latestAutomationOccurrenceAtOrBefore(`${minute} ${hour} * * *`, after, now)
    if (slot !== null && slot > after) {
      return 'daily'
    }
  }
  if (setting.afterTurns !== null && endedTurns >= setting.afterTurns) {
    return 'turns'
  }
  const used = context?.used
  const tokens =
    used?.kind === 'report'
      ? used.usedTokens
      : used?.kind === 'estimate'
        ? contextTokensFromUsage(used.usage)
        : null
  if (setting.contextTokens !== null && tokens !== null && tokens >= setting.contextTokens) {
    return 'context'
  }
  const threshold = setting.contextPercent
  if (threshold != null) {
    if (used?.kind === 'percentage') {
      return used.percentage >= threshold ? 'context' : null
    }
    // Compare counts before rounding: a displayed 80% can still be below the limit.
    const capacity = used?.kind === 'report' ? used.windowTokens : context?.window?.tokens
    if (tokens !== null && capacity && capacity > 0 && tokens * 100 >= capacity * threshold) {
      return 'context'
    }
  }
  return null
}
