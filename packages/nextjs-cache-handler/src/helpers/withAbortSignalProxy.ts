import { withAbortSignal } from "./withAbortSignal";

export type WithAbortSignalProxy<T> = T & {
  /** Without a signal, commands are not bounded. */
  withAbortSignal(signal?: AbortSignal): T;
};

/**
 * Makes every command called through `withAbortSignal(signal)` reject once
 * `signal` aborts.
 *
 * When `obj` has a native `withAbortSignal` (node-redis), commands are sent
 * through it, so queued commands that were not written yet are cancelled.
 * The result is raced against the signal in every case, because a command
 * already written to a socket that never answers (a hung Redis) is not
 * cancelled natively.
 */
export function withAbortSignalProxy<T extends object>(
  obj: T,
  defaultSignal?: AbortSignal,
): WithAbortSignalProxy<T> {
  const nativeWithAbortSignal =
    "withAbortSignal" in obj && typeof obj.withAbortSignal === "function"
      ? (signal: AbortSignal) =>
          (obj as WithAbortSignalProxy<T>).withAbortSignal(signal)
      : undefined;

  function createProxy(signal?: AbortSignal): WithAbortSignalProxy<T> {
    const handler: ProxyHandler<T> = {
      get(target, prop, receiver) {
        if (prop === "withAbortSignal") {
          return (s?: AbortSignal) => createProxy(s);
        }

        const source =
          signal && nativeWithAbortSignal
            ? nativeWithAbortSignal(signal)
            : target;
        const thisArg = source === target ? receiver : source;
        const orig = Reflect.get(source, prop, thisArg);

        if (typeof orig !== "function") return orig;

        return (...args: unknown[]) =>
          withAbortSignal(() => orig.apply(thisArg, args), signal);
      },
    };

    return new Proxy(obj, handler) as WithAbortSignalProxy<T>;
  }

  return createProxy(defaultSignal);
}
