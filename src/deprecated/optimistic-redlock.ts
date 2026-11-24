/**
 * @deprecated Deep import of internal classes, kept for compatibility and removed in 2.0.0.
 * Use `RedlockToolkit.acquireOptimistic()` / `updateOptimistic()` from `@trishchuk/redlock-toolkit`.
 */
import { warnDeprecatedSubpath } from "./warn";

warnDeprecatedSubpath("algorithms/optimistic-redlock");

export * from "../algorithms/optimistic-redlock";
export { default } from "../algorithms/optimistic-redlock";
