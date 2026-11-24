const warned = new Set<string>();

/**
 * Emit a DeprecationWarning once per process for a deprecated deep import.
 * Runs only when the deprecated entry point itself is loaded, never for the main package entry.
 */
export function warnDeprecatedSubpath(subpath: string): void {
  if (warned.has(subpath)) return;
  warned.add(subpath);
  process.emitWarning(
    `"@trishchuk/redlock-toolkit/${subpath}" exposes internal classes and is deprecated; ` +
      "it will be removed in 2.0.0. Use the RedlockToolkit API from the package root instead.",
    { type: "DeprecationWarning", code: "REDLOCK_TOOLKIT_DEEP_IMPORT" },
  );
}
