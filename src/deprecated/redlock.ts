/**
 * @deprecated Deep import of internal classes, kept for compatibility and removed in 2.0.0.
 * Use `RedlockToolkit` from `@trishchuk/redlock-toolkit`.
 */
import { warnDeprecatedSubpath } from "./warn";

warnDeprecatedSubpath("algorithms/redlock");

export * from "../algorithms/redlock";
export { default } from "../algorithms/redlock";
