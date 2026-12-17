// Operators can open secondary inputs after the first batch has been emitted.
function inputPaths(steps) {
  const paths = []
  for (const step of steps) {
    for (const key of ['file', 'rules_file', 'rulesFile']) {
      const path = step?.args?.[key]
      if (typeof path === 'string' && path) paths.push(path)
    }
  }
  return paths
}

function wasmNeedsPolicy(planJson, options) {
  let steps
  try {
    steps = JSON.parse(planJson)?.steps
  } catch {
    // Let the pipeline parser report invalid plans.
  }
  if (!Array.isArray(steps)) steps = []
  const hasInputs = inputPaths(steps).length > 0
  if (options.allowFs && hasInputs) throw new Error('Wasm cannot read host file inputs. Use native execution for file-based steps.')
  return options.allowFs || options.allowSpill || options.allowRulesFile || options.workspaceRoot ||
    hasInputs || steps.some(step => step?.args?.spill_dir || step?.args?.spillDir)
}

module.exports = { inputPaths, wasmNeedsPolicy }
