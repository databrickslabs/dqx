// Fix hints for Spark error classes, shown under a row filter that Spark could
// not analyse (issue #1823). The backend returns the task runner's English hint;
// classes listed here are shown in the user's language instead, with any SQL
// example left as written. Other classes fall back to the backend's hint.

const HINT_KEYS: Readonly<Record<string, string>> = {
  "INVALID_PARAMETER_VALUE.DATETIME_UNIT": "monitoredTables.rowFilterHintDatetimeUnit",
};

/**
 * The hint to show for a Spark error class: the translated text when the class has
 * one, otherwise the backend's *hint* (or null when there is none).
 */
export function rowFilterHintText(
  t: (key: string) => string,
  errorClass: string | null | undefined,
  hint: string | null | undefined,
): string | null {
  const key = errorClass ? HINT_KEYS[errorClass] : undefined;
  return key ? t(key) : (hint ?? null);
}
