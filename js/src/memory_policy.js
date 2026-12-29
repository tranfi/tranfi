/** Only the Node host can map spill storage to disk. */
const {
  SPILLABLE_KEYS, parseMemorySize, memoryForEngine, argsOf, positiveInt, loadPlan,
  blockingSteps, keyStateSteps, estimateKeyStateStepBytes, prepareInMemoryPlan
} = require('./memory_common.js')

function pivotStepCanUseNativeSpill(step) {
  const args = argsOf(step)
  if (step.op !== 'pivot' || args.sorted === true) return false
  return (Array.isArray(args.categories) && args.categories.length > 0) || positiveInt(args.max_categories) !== null
}

function blockingStepCanUseNativeSpill(step) {
  return step.op === 'sort' || pivotStepCanUseNativeSpill(step)
}

function keyStateStepCanUseNativeSpill(step) {
  return SPILLABLE_KEYS.has(step.op) && argsOf(step).sorted !== true
}

function injectNativeSpill(plan, spillDir, memoryBytes) {
  for (const step of plan.steps) {
    if (!blockingStepCanUseNativeSpill(step) && !keyStateStepCanUseNativeSpill(step)) continue
    if (!step.args || typeof step.args !== 'object') step.args = {}
    step.args.spill_dir = spillDir
    if (memoryBytes !== null) step.args.spill_memory_bytes = memoryBytes
  }
  return JSON.stringify(plan)
}

function prepareNativePlan(planJson, options = {}) {
  const { spillDir, memory } = options
  if (!spillDir) return prepareInMemoryPlan(planJson, options)

  const plan = loadPlan(planJson)
  const memoryBytes = parseMemorySize(memory)
  const blocking = blockingSteps(plan.steps)
  const keys = keyStateSteps(plan.steps)
  const unsupportedKey = keys.find(step => !keyStateStepCanUseNativeSpill(step))
  if (unsupportedKey) {
    throw new Error("spillDir was requested, but native spill is not implemented yet for key-state step '" + unsupportedKey.op + "'")
  }
  const unsupported = blocking.find(step => !blockingStepCanUseNativeSpill(step))
  if (unsupported) {
    throw new Error("spillDir was requested, but native spill is not implemented yet for blocking step '" + unsupported.op + "'")
  }
  if (blocking.length || keys.length) return injectNativeSpill(plan, spillDir, memoryBytes)
  return typeof planJson === 'string' ? planJson : JSON.stringify(plan)
}

function validateNativeMemoryPolicy(planJson, { allowBlocking = false, memory, spillDir } = {}) {
  const memoryBytes = parseMemorySize(memory)
  const prepared = prepareNativePlan(planJson, { allowBlocking, memory, spillDir })
  const plan = loadPlan(prepared)
  const keySteps = keyStateSteps(plan.steps)

  if (memoryBytes === null || keySteps.length === 0) return null
  let estimated = 0
  for (const step of keySteps) estimated += estimateKeyStateStepBytes(step)
  return estimated
}

module.exports = {
  parseMemorySize,
  memoryForEngine,
  prepareNativePlan,
  validateNativeMemoryPolicy,
  estimateKeyStateStepBytes
}
