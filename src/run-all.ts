/** Runs every task in turn, then throws what failed, so one failure shields no other. */
export async function runAll(
  problem: string,
  tasks: readonly (() => Promise<void>)[],
): Promise<void> {
  const failures: unknown[] = [];
  for (const task of tasks) {
    try {
      await task();
    } catch (failure) {
      failures.push(failure);
    }
  }
  if (failures.length > 0) throw new AggregateError(failures, problem);
}
