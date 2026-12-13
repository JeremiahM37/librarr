import { useSyncExternalStore } from "react";
import { catalog } from "./catalog";
export type Locale = "en" | "ru" | "fr";
export type TranslationKey = keyof typeof catalog.en;
// Each language is named in itself (shown as the tooltip of its code in the
// header menu), so a reader who cannot read the current one finds their own.
export const locales: ReadonlyArray<{ code: Locale; label: string }> = [
  { code: "en", label: "English" },
  { code: "fr", label: "Français" },
  { code: "ru", label: "Русский" },
];
const event = "librarr:language";
const storageKey = "librarr_lang";
function isLocale(value: string | null | undefined): value is Locale {
  return locales.some((locale) => locale.code === value);
}
// A saved choice wins; otherwise the first browser language we have a
// catalog for, so a French or Russian browser starts in its own language.
const current = (): Locale => {
  const saved = localStorage.getItem(storageKey);
  if (isLocale(saved)) return saved;
  for (const tag of navigator.languages ?? [navigator.language]) {
    const base = tag?.toLowerCase().split("-")[0];
    if (isLocale(base)) return base;
  }
  return "en";
};
document.documentElement.lang = current();
function subscribe(listener: () => void) {
  window.addEventListener(event, listener);
  window.addEventListener("storage", listener);
  return () => {
    window.removeEventListener(event, listener);
    window.removeEventListener("storage", listener);
  };
}
export function setLanguage(locale: Locale) {
  localStorage.setItem(storageKey, locale);
  document.documentElement.lang = locale;
  window.dispatchEvent(new Event(event));
}
export function translate(
  locale: Locale,
  key: TranslationKey,
  values: Record<string, string | number> = {},
) {
  const selected: Partial<Record<TranslationKey, string>> = catalog[locale];
  let result = selected[key] || catalog.en[key];
  for (const [name, value] of Object.entries(values))
    result = result.replaceAll(`{${name}}`, String(value));
  return result;
}
export function useTranslation() {
  const locale = useSyncExternalStore(subscribe, current);
  return {
    locale,
    t: (key: TranslationKey, values?: Record<string, string | number>) =>
      translate(locale, key, values),
    setLanguage,
  };
}
