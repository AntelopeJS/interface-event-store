export type Report = (failure: Error) => void;

export async function runAll(
  problem: string,
  tasks: readonly ((report: Report) => Promise<void>)[],
): Promise<void> {
  const failures: unknown[] = [];
  const report: Report = (failure) => {
    failures.push(failure);
  };
  for (const task of tasks) {
    try {
      await task(report);
    } catch (failure) {
      failures.push(failure);
    }
  }
  if (failures.length > 0) throw new AggregateError(failures, problem);
}
